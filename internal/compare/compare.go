package compare

import (
	"bytes"
	"cmp"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"math"
	"slices"
	"strings"

	"github.com/ennes323/perilea/internal/domain"
)

var errNotCanonical = errors.New("cannot encode comparison as canonical JSON")

// eligibleRun keeps matrix runs that no retry replaced, optionally of one step.
func eligibleRun(run domain.Run, stepName string) bool {
	return run.Scope == domain.RunScopeMatrix && run.SupersededBy == "" && (stepName == "" || run.StepName == stepName)
}

// cohortRows is how one cohort splits its observations into rows and residual cells.
type cohortRows struct {
	groupBy      []string
	residualAxes []string
}

type rowKey struct {
	cohortID, armName, groupKey, variantName string
	revision                                 int
	stepName, variantID                      string
}

type builtRows struct {
	rows        []domain.CompareRow
	warnings    []domain.CompareDriftWarning
	succeeded   []domain.Run
	metricNames []string
}

// buildRows groups observations by row identity and counts each run once per row.
// Every observation's CohortID must name a cohort.
func buildRows(observations []Observation, cohorts map[string]cohortRows) builtRows {
	groups := make(map[rowKey][]Observation)
	groupValues := make(map[rowKey]map[string]any)
	for _, obs := range observations {
		cohort := cohorts[obs.CohortID]
		var values map[string]any
		if len(cohort.groupBy) > 0 {
			values = normalizedVars(pickVars(obs.MatrixVars, cohort.groupBy))
		}
		key := rowKey{cohortID: obs.CohortID, armName: obs.ArmName, groupKey: domain.CanonicalGroupValuesKey(values),
			variantName: obs.VariantName, revision: obs.Revision, stepName: obs.StepName, variantID: obs.VariantID}
		groups[key] = append(groups[key], obs)
		groupValues[key] = values
	}

	var out builtRows
	out.rows = make([]domain.CompareRow, 0, len(groups))
	if len(groups) == 0 {
		out.warnings = []domain.CompareDriftWarning{{Kind: "no_observations", Message: "No runs match the comparison."}}
	}
	metricNames := make(map[string]struct{})
	type stepKey struct{ cohortID, stepName string }
	cellsByStep := make(map[stepKey]map[string]struct{})
	cellsByRow := make(map[rowKey]map[string]struct{}, len(groups))
	seenRuns := make(map[string]bool)
	// Sort the keys we already encoded during grouping, once for both report and evidence.
	keys := slices.SortedFunc(maps.Keys(groups), compareRowKeys)
	for _, key := range keys {
		group := groups[key]
		first := group[0]
		cohort := cohorts[key.cohortID]
		row := domain.CompareRow{
			VariantID:      key.variantID,
			VariantName:    key.variantName,
			CohortID:       key.cohortID,
			ArmName:        key.armName,
			ArmVars:        first.ArmVars,
			GroupValues:    groupValues[key],
			ResidualAxes:   slices.Clone(cohort.residualAxes),
			StepName:       key.stepName,
			Revision:       key.revision,
			LatestRevision: first.LatestRevision,
			Metrics:        make(map[string]domain.CompareMetricStat),
		}
		label := rowLabel(row)
		cells := make(map[string]struct{}, len(group))
		sk := stepKey{key.cohortID, key.stepName}
		stepCells := cellsByStep[sk]
		if stepCells == nil {
			stepCells = make(map[string]struct{})
			cellsByStep[sk] = stepCells
		}
		succeededByCell := make(map[string][]string)
		slices.SortFunc(group, func(a, b Observation) int { return strings.Compare(a.Run.ID, b.Run.ID) })
		group = slices.CompactFunc(group, func(a, b Observation) bool { return a.Run.ID == b.Run.ID })
		for _, obs := range group {
			run := obs.Run
			if row.SnapshotCommit == "" {
				row.SnapshotCommit = run.SnapshotCommit
			}
			if row.CodeTreeHash == "" {
				row.CodeTreeHash = run.CodeTreeHash
			}
			residual := obs.MatrixVars
			var cell string
			if len(cohort.groupBy) == 0 {
				cell = cellKey(residual)
			} else {
				residual, cell = domain.ResidualMatrixVars(residual, cohort.groupBy)
			}
			cells[cell] = struct{}{}
			stepCells[cell] = struct{}{}
			// A run that several cohorts share repeats its warnings once.
			firstSeen := !seenRuns[run.ID]
			seenRuns[run.ID] = true
			if firstSeen {
				for _, warning := range run.Warnings {
					if warning != "" && !(run.Status == domain.RunStatusCancelled && strings.HasPrefix(warning, "shared_gpu:")) {
						out.warnings = append(out.warnings, domain.CompareDriftWarning{
							Kind: "run_warning", VariantName: row.VariantName, Message: warning, RunIDs: []string{run.ID},
						})
					}
				}
			}
			switch run.Status {
			case domain.RunStatusSucceeded:
				row.SucceededCount++
				row.RunIDs = append(row.RunIDs, run.ID)
				if firstSeen {
					out.succeeded = append(out.succeeded, run)
				}
				succeededByCell[cell] = append(succeededByCell[cell], run.ID)
				for name, value := range numericMetrics(run.Metrics) {
					stat := row.Metrics[name]
					stat.Values = append(stat.Values, domain.CompareSeedValue{
						RunID: run.ID, CellKey: cell, MatrixVars: residual, Value: value,
					})
					row.Metrics[name] = stat
				}
			case domain.RunStatusFailed, domain.RunStatusLost, domain.RunStatusBlocked:
				row.FailedCount++
				row.FailedRunIDs = append(row.FailedRunIDs, run.ID)
			case domain.RunStatusQueued, domain.RunStatusAssigned,
				domain.RunStatusPreparing, domain.RunStatusRunning:
				row.ActiveCount++
				row.ActiveRunIDs = append(row.ActiveRunIDs, run.ID)
			}
		}
		for cell, runIDs := range succeededByCell {
			if len(runIDs) > 1 {
				out.warnings = append(out.warnings, domain.CompareDriftWarning{
					Kind:        "duplicate_cell_key",
					VariantName: row.VariantName,
					Message:     fmt.Sprintf("%s step %q has %d observations for cell_key %s", label, row.StepName, len(runIDs), cell),
					RunIDs:      runIDs,
				})
			}
		}
		if row.SnapshotCommit == "" && row.Revision == row.LatestRevision {
			row.SnapshotCommit = first.SnapshotCommit
		}
		if row.CodeTreeHash == "" && row.Revision == row.LatestRevision {
			row.CodeTreeHash = first.CodeTreeHash
		}
		for name, stat := range row.Metrics {
			row.Metrics[name] = summarizeMetric(name, stat.Values)
			metricNames[name] = struct{}{}
		}
		out.rows = append(out.rows, row)
		cellsByRow[key] = cells
	}

	out.metricNames = slices.AppendSeq(make([]string, 0, len(metricNames)), maps.Keys(metricNames))
	slices.Sort(out.metricNames)
	sortedCellsByStep := make(map[stepKey][]string, len(cellsByStep))
	for step, cells := range cellsByStep {
		sortedCellsByStep[step] = slices.Sorted(maps.Keys(cells))
	}
	for i, row := range out.rows {
		cells := cellsByRow[keys[i]]
		sortedCells := sortedCellsByStep[stepKey{row.CohortID, row.StepName}]
		if len(cells) == len(sortedCells) {
			continue
		}
		var missing []string
		for _, cell := range sortedCells {
			if _, found := cells[cell]; !found {
				missing = append(missing, cell)
			}
		}
		out.warnings = append(out.warnings, domain.CompareDriftWarning{
			Kind:        "missing_seeds",
			VariantName: row.VariantName,
			Message:     fmt.Sprintf("%sr%d step %q is missing matrix cells %s", rowQualifier(row), row.Revision, row.StepName, strings.Join(missing, ", ")),
		})
	}
	out.warnings = append(out.warnings, reproducibilityWarnings(out.succeeded)...)
	slices.SortFunc(out.warnings, compareWarnings)
	return out
}

// With no cohort, arm, or group values this is the cmp:v1 row order.
func compareRowKeys(a, b rowKey) int {
	return cmp.Or(cmp.Compare(a.cohortID, b.cohortID), cmp.Compare(a.armName, b.armName),
		cmp.Compare(a.groupKey, b.groupKey), cmp.Compare(a.variantName, b.variantName),
		cmp.Compare(b.revision, a.revision), cmp.Compare(a.stepName, b.stepName), cmp.Compare(a.variantID, b.variantID))
}

// rowLabel names a row in messages; a cmp:v1 row reads variant@rN.
func rowLabel(row domain.CompareRow) string {
	return identityLabel(row.CohortID, row.ArmName, row.GroupValues, row.VariantName, row.Revision)
}

func identityLabel(cohortID, armName string, groupValues map[string]any, variantName string, revision int) string {
	label := fmt.Sprintf("%s@r%d", variantName, revision)
	if armName != "" {
		label = fmt.Sprintf("%s[%s]@r%d", armName, variantName, revision)
	}
	if len(groupValues) > 0 {
		label += " " + domain.CanonicalGroupValuesKey(groupValues)
	}
	if cohortID != "" {
		label = cohortID + "/" + label
	}
	return label
}

// rowQualifier prefixes a variant-scoped message with the rest of the row identity.
func rowQualifier(row domain.CompareRow) string {
	var parts []string
	if row.CohortID != "" {
		parts = append(parts, "cohort "+row.CohortID)
	}
	if row.ArmName != "" {
		parts = append(parts, "arm "+row.ArmName)
	}
	if len(row.GroupValues) > 0 {
		parts = append(parts, "group "+domain.CanonicalGroupValuesKey(row.GroupValues))
	}
	if len(parts) == 0 {
		return ""
	}
	return strings.Join(parts, " ") + " "
}

func pickVars(vars map[string]any, keys []string) map[string]any {
	picked := make(map[string]any, len(keys))
	for _, key := range keys {
		if value, ok := vars[key]; ok {
			picked[key] = value
		}
	}
	return picked
}

// normalizedVars gives equal numbers one spelling, as CompareQuery.Equal compares them.
// Decoded matrix vars always encode.
func normalizedVars(vars map[string]any) map[string]any {
	out, err := normalizeVars(vars)
	if err != nil {
		panic(fmt.Sprintf("vars are not JSON-encodable: %v", err))
	}
	return out
}

func normalizeVars(vars map[string]any) (map[string]any, error) {
	if len(vars) == 0 {
		return nil, nil
	}
	data, err := domain.CanonicalJSON(vars)
	if err != nil {
		return nil, err
	}
	var out map[string]any
	if err := domain.UnmarshalJSONNumbers(data, &out); err != nil {
		return nil, err
	}
	return out, nil
}

func finiteStats(rows []domain.CompareRow) bool {
	finite := func(v float64) bool { return !math.IsNaN(v) && !math.IsInf(v, 0) }
	for _, row := range rows {
		for _, stat := range row.Metrics {
			if !finite(stat.Mean) || !finite(stat.Std) || !finite(stat.Min) || !finite(stat.Max) ||
				(stat.Delta != nil && !finite(*stat.Delta)) || (stat.RelDeltaPct != nil && !finite(*stat.RelDeltaPct)) {
				return false
			}
		}
	}
	return true
}

func cellKey(vars map[string]any) string {
	if len(vars) == 0 {
		return "{}"
	}
	key, err := domain.CanonicalJSON(vars)
	if err != nil {
		return "{}"
	}
	return string(key)
}

func numericMetrics(raw json.RawMessage) map[string]float64 {
	if len(raw) == 0 {
		return nil
	}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.UseNumber()
	var object map[string]any
	if err := decoder.Decode(&object); err != nil || decoder.Decode(new(any)) != io.EOF {
		return nil
	}
	values := make(map[string]float64)
	flattenMetrics(values, object, "")
	return values
}

func isMetricMetadataKey(name string) bool {
	if name == "metric_context" || strings.HasPrefix(name, "metric_context.") ||
		name == "eval_protocol" || strings.HasPrefix(name, "eval_protocol.") {
		return true
	}
	first, _, _ := strings.Cut(name, ".")
	return strings.HasSuffix(first, "_condition")
}

func flattenMetrics(values map[string]float64, object map[string]any, prefix string) {
	// Sorted keys give a literal dotted key precedence over the same nested path.
	for _, key := range slices.Sorted(maps.Keys(object)) {
		name := prefix + key
		if isMetricMetadataKey(name) {
			continue
		}
		delete(values, name) // A nonnumeric literal also shadows the nested value.
		switch value := object[key].(type) {
		case map[string]any:
			flattenMetrics(values, value, name+".")
		case json.Number:
			number, err := value.Float64()
			if err == nil && !math.IsNaN(number) && !math.IsInf(number, 0) {
				values[name] = number
			}
		}
	}
}

func summarizeMetric(name string, values []domain.CompareSeedValue) domain.CompareMetricStat {
	slices.SortFunc(values, compareValues)
	stat := domain.CompareMetricStat{Metric: name, Count: len(values), Values: values}
	numbers := make([]float64, len(values))
	for i, value := range values {
		numbers[i] = value.Value
	}
	stat.Mean, stat.Std, stat.Min, stat.Max = summarizeNumbers(numbers)
	return stat
}

func summarizeNumbers(values []float64) (mean, std, low, high float64) {
	if len(values) == 0 {
		return
	}
	low, high = values[0], values[0]
	for _, value := range values {
		mean += value
		low = min(low, value)
		high = max(high, value)
	}
	mean /= float64(len(values))
	if len(values) > 1 {
		var sumSq float64
		for _, value := range values {
			diff := value - mean
			sumSq += diff * diff
		}
		std = math.Sqrt(sumSq / float64(len(values)-1))
		// Keep ordinary results byte-stable. Retry only overflowing intermediates
		// in units of the largest magnitude, then restore the original units.
		if !isFiniteFloat(mean) || !isFiniteFloat(std) {
			scale := max(math.Abs(low), math.Abs(high))
			if !isFiniteFloat(scale) || scale == 0 {
				return
			}
			var scaledMean, scaledSq float64
			for _, value := range values {
				scaledMean += value / scale
			}
			scaledMean /= float64(len(values))
			for _, value := range values {
				diff := value/scale - scaledMean
				scaledSq += diff * diff
			}
			if !isFiniteFloat(mean) {
				mean = scaledMean * scale
			}
			std = math.Sqrt(scaledSq/float64(len(values)-1)) * scale
		}
	}
	return
}

// applyBaseline sets each row's metric deltas against the row that base names.
func applyBaseline(rows []domain.CompareRow, base []int) {
	for i, row := range rows {
		if base[i] < 0 {
			continue
		}
		for name, stat := range row.Metrics {
			b, found := rows[base[i]].Metrics[name]
			if !found {
				continue
			}
			delta := stat.Mean - b.Mean
			if math.IsInf(delta, 0) {
				continue
			}
			stat.Delta = &delta
			if b.Mean != 0 {
				relative := delta / math.Abs(b.Mean) * 100
				if !math.IsInf(relative, 0) {
					stat.RelDeltaPct = &relative
				}
			}
			row.Metrics[name] = stat
		}
	}
}

func reproducibilityWarnings(runs []domain.Run) []domain.CompareDriftWarning {
	if len(runs) < 2 {
		return nil
	}
	runIDs := make([]string, 0, len(runs))
	for _, run := range runs {
		runIDs = append(runIDs, run.ID)
	}
	slices.Sort(runIDs)
	var warnings []domain.CompareDriftWarning
	checkField := func(kind, message string, field func(domain.Run) string) {
		first := field(runs[0])
		if slices.ContainsFunc(runs[1:], func(run domain.Run) bool { return field(run) != first }) {
			warnings = append(warnings, domain.CompareDriftWarning{Kind: kind, Message: message, RunIDs: slices.Clone(runIDs)})
		}
	}
	checkField("dataset_drift", "Succeeded runs used different dataset manifests.", func(run domain.Run) string {
		encoded, _ := domain.CanonicalJSON(run.DatasetManifests)
		return string(encoded)
	})
	checkField("base_weights_drift", "Succeeded runs used different base weight checksums.", func(run domain.Run) string {
		encoded, _ := domain.CanonicalJSON(run.BaseWeightsSHA256)
		return string(encoded)
	})
	checkField("env_drift", "Succeeded runs declared different environment hashes.", func(run domain.Run) string {
		return run.DeclaredEnvHash
	})
	return warnings
}

func compareWarnings(a, b domain.CompareDriftWarning) int {
	return cmp.Or(
		strings.Compare(a.Kind, b.Kind),
		strings.Compare(a.VariantName, b.VariantName),
		strings.Compare(a.Message, b.Message),
		slices.Compare(a.RunIDs, b.RunIDs),
	)
}

func compareValues(a, b domain.CompareSeedValue) int {
	return cmp.Or(strings.Compare(a.CellKey, b.CellKey), strings.Compare(a.RunID, b.RunID))
}
