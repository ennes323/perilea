package compare

import (
	"encoding/json"
	"fmt"
	"maps"
	"math"
	"slices"
	"strings"

	"github.com/ennes323/perilea/internal/domain"
)

// EnrichInterpretation adds plan intent and measurement evidence to an Aggregate
// report. Its rows already identify the selected variants, revisions and runs.
func EnrichInterpretation(report *domain.CompareReport, variants []domain.Variant, runs []domain.Run, planSpec *domain.PlanSpec, configs map[string]json.RawMessage) {
	report.Interpretation = buildInterpretation(*report, runs, planSpec, configs)
}

func buildInterpretation(report domain.CompareReport, runs []domain.Run, spec *domain.PlanSpec, configs map[string]json.RawMessage) *domain.CompareInterpretation {
	out := &domain.CompareInterpretation{}
	if report.BaselineVariant != "" {
		out.BaselineVariant, out.BaselineSource = report.BaselineVariant, "query"
	}
	if spec != nil && spec.Research != nil {
		out.PrimaryMetric = spec.Research.PrimaryMetric
		if out.BaselineVariant == "" && spec.Research.Baseline != "" {
			out.BaselineVariant, out.BaselineSource = spec.Research.Baseline, "plan_research"
		}
	}
	base, isBase := baselineSelector{variant: out.BaselineVariant}.resolve(report.Rows)
	interpretRows(out, report.Rows, cohortInterpretation{base: base, isBase: isBase, spec: spec}, newFlatCache(runs, configs))
	return out
}

// cohortInterpretation is how interpretRows reads the rows of one cohort.
type cohortInterpretation struct {
	base   []int
	isBase []bool
	spec   *domain.PlanSpec
	// identity marks Named Arm and grouped pairs with code and var changes.
	identity bool
	// active states that the cohort has a baseline, so a row without one is a limitation.
	active bool
	// grouped marks a group-by sweep, where against_baseline acceptance never applies.
	grouped bool
}

// interpretRows adds the cell, missing-metric, paired, and side-effect analyses of one
// cohort's rows. A baseline row is never a candidate.
func interpretRows(out *domain.CompareInterpretation, rows []domain.CompareRow, c cohortInterpretation, flat *flatCache) {
	var targets []string
	research := c.spec != nil && c.spec.Research != nil
	if research {
		targets = metricSteps(*c.spec)
	}
	// Each call is scoped to one cohort. Keep steps separate even for a shared baseline.
	namesByStep := map[string]map[string]bool{}
	for _, row := range rows {
		names := namesByStep[row.StepName]
		if names == nil {
			names = map[string]bool{}
			namesByStep[row.StepName] = names
		}
		for name := range row.Metrics {
			names[name] = true
		}
		for _, id := range row.RunIDs {
			for name, val := range flat.get(id, false, false) {
				if !isMetricMetadataKey(name) && isNullOrNonFiniteMetricValue(val) {
					names[name] = true
				}
			}
		}
	}
	sortedNames := make(map[string][]string, len(namesByStep))
	for step, names := range namesByStep {
		sortedNames[step] = slices.Sorted(maps.Keys(names))
	}
	byRow := make([]map[string]domain.CompareMetricCellBreakdown, len(rows))
	for i, row := range rows {
		byRow[i] = make(map[string]domain.CompareMetricCellBreakdown, len(row.Metrics))
		for _, name := range slices.Sorted(maps.Keys(row.Metrics)) {
			b := collapseCells(row, row.Metrics[name], out)
			out.CellBreakdowns = append(out.CellBreakdowns, b)
			byRow[i][name] = b
		}
		findMissingMetrics(row, sortedNames[row.StepName], flat, out)
	}
	for i, row := range rows {
		if c.isBase[i] || row.SucceededCount == 0 {
			continue
		}
		var baseline domain.CompareRow
		paired := map[string]domain.PairedMetricComparison{}
		if base := c.base[i]; base >= 0 && rows[base].SucceededCount > 0 {
			baseline = rows[base]
			for _, name := range slices.Sorted(maps.Keys(byRow[i])) {
				if b, found := byRow[base][name]; found {
					p, ok := pairCells(byRow[i][name], b, out)
					if !ok {
						continue
					}
					if c.identity {
						changed := rows[i].CodeTreeHash != rows[base].CodeTreeHash || rows[i].VariantID != rows[base].VariantID
						p.CodeChanged = &changed
						p.ChangedVars = changedVars(rows[i], rows[base])
					}
					out.Paired = append(out.Paired, p)
					paired[name] = p
				}
			}
		} else if c.active && c.identity {
			out.Limitations = append(out.Limitations, domain.CompareLimitation{
				Kind: LimitationBaselineUnobserved, VariantName: row.VariantName, CohortID: row.CohortID, ArmName: row.ArmName,
				GroupValues: row.GroupValues, StepName: row.StepName,
				Message: fmt.Sprintf("%s step %q has no baseline row with succeeded observations; no delta or paired comparison", rowLabel(row), row.StepName),
			})
		}
		if research {
			assessSideEffects(row, baseline, paired, *c.spec, targets, c.grouped, flat, out)
		}
	}
}

// LimitationBaselineUnobserved marks a candidate whose baseline has no succeeded observations.
const LimitationBaselineUnobserved domain.CompareLimitationKind = "baseline_unobserved"

// changedVars lists the arm vars and group axes whose values differ between two rows.
func changedVars(candidate, base domain.CompareRow) []string {
	var keys []string
	for _, pair := range [][2]map[string]any{{candidate.ArmVars, base.ArmVars}, {candidate.GroupValues, base.GroupValues}} {
		for _, k := range slices.Concat(slices.Collect(maps.Keys(pair[0])), slices.Collect(maps.Keys(pair[1]))) {
			a, okA := pair[0][k]
			b, okB := pair[1][k]
			if okA != okB || !canonicalEqual(a, b) {
				keys = append(keys, k)
			}
		}
	}
	slices.Sort(keys)
	return slices.Compact(keys)
}

func collapseCells(row domain.CompareRow, stat domain.CompareMetricStat, out *domain.CompareInterpretation) domain.CompareMetricCellBreakdown {
	b := domain.CompareMetricCellBreakdown{VariantName: row.VariantName, CohortID: row.CohortID, ArmName: row.ArmName, GroupValues: row.GroupValues,
		Revision: row.Revision, StepName: row.StepName, Metric: stat.Metric, ObservationCount: stat.Count}
	var means []float64
	var repeated, ids []string
	// Values are sorted by canonical cell key, then by run ID.
	for values := stat.Values; len(values) > 0; {
		first := values[0]
		cell := domain.CompareCellSummary{CellKey: first.CellKey, MatrixVars: first.MatrixVars, Min: first.Value, Max: first.Value}
		for len(values) > 0 && values[0].CellKey == cell.CellKey {
			v := values[0]
			cell.RunIDs = append(cell.RunIDs, v.RunID)
			cell.Mean += v.Value
			cell.Min, cell.Max = min(cell.Min, v.Value), max(cell.Max, v.Value)
			values = values[1:]
		}
		cell.ObservationCount = len(cell.RunIDs)
		cell.Mean /= float64(cell.ObservationCount)
		cell.Repeated = cell.ObservationCount > 1
		if cell.Repeated {
			repeated = append(repeated, cell.CellKey)
			ids = append(ids, cell.RunIDs...)
		}
		if cell.Mean == 0 {
			b.ZeroCellCount++
		}
		means = append(means, cell.Mean)
		b.Cells = append(b.Cells, cell)
	}
	b.UniqueCellCount = len(b.Cells)
	b.CellMean, b.CellStd, _, _ = summarizeNumbers(means)
	if len(repeated) > 0 {
		slices.Sort(ids)
		out.Limitations = append(out.Limitations, domain.CompareLimitation{
			Kind: domain.LimitationRepeatedCellObservations, VariantName: row.VariantName, CohortID: row.CohortID, ArmName: row.ArmName, GroupValues: row.GroupValues,
			StepName: row.StepName, Metric: stat.Metric, CellKeys: repeated, RunIDs: ids,
			Message: fmt.Sprintf("%s %s %s has %d observations across %d distinct cells", rowLabel(row), row.StepName, stat.Metric, stat.Count, b.UniqueCellCount),
		})
	}
	return b
}

func isNullOrNonFiniteMetricValue(v any) bool {
	if v == nil {
		return true
	}
	switch x := v.(type) {
	case json.Number:
		f, err := x.Float64()
		return err != nil || math.IsNaN(f) || math.IsInf(f, 0)
	case string:
		switch strings.ToLower(strings.TrimSpace(x)) {
		case "nan", "+nan", "-nan", "inf", "+inf", "-inf", "infinity", "+infinity", "-infinity":
			return true
		}
	}
	return false
}

func findMissingMetrics(row domain.CompareRow, names []string, flat *flatCache, out *domain.CompareInterpretation) {
	for _, name := range names {
		stat := row.Metrics[name]
		if stat.Count >= row.SucceededCount {
			continue
		}
		m := domain.CompareMissingMetric{VariantName: row.VariantName, CohortID: row.CohortID, ArmName: row.ArmName, GroupValues: row.GroupValues,
			Revision: row.Revision, StepName: row.StepName, Metric: name, FiniteCount: stat.Count}
		finite := map[string]bool{}
		for _, value := range stat.Values {
			finite[value.RunID] = true
			if value.Value == 0 {
				m.ZeroCount++
			}
		}
		for _, id := range row.RunIDs {
			if !finite[id] {
				if _, present := flat.get(id, false, false)[name]; present {
					m.NullRunIDs = append(m.NullRunIDs, id)
				} else {
					m.MissingRunIDs = append(m.MissingRunIDs, id)
				}
			}
		}
		m.NullCount, m.MissingCount = len(m.NullRunIDs), len(m.MissingRunIDs)
		switch {
		case m.MissingCount == row.SucceededCount:
			m.Status = "all_missing"
		case m.NullCount == row.SucceededCount:
			m.Status = "all_null"
		case m.NullCount > 0:
			m.Status = "partial_null"
		default:
			m.Status = "partial_missing"
		}
		m.Message = fmt.Sprintf("%s: %d null/undefined, %d missing, %d finite (%d equal to 0)", name, m.NullCount, m.MissingCount, m.FiniteCount, m.ZeroCount)
		out.MissingMetrics = append(out.MissingMetrics, m)
		ids := append(slices.Clone(m.NullRunIDs), m.MissingRunIDs...)
		slices.Sort(ids)
		out.Limitations = append(out.Limitations, domain.CompareLimitation{
			Kind: domain.LimitationNullOrUndefinedMetric, VariantName: row.VariantName, CohortID: row.CohortID, ArmName: row.ArmName, GroupValues: row.GroupValues,
			StepName: row.StepName, Metric: name, RunIDs: ids, Message: m.Message,
		})
	}
}

func pairCells(candidate, base domain.CompareMetricCellBreakdown, out *domain.CompareInterpretation) (domain.PairedMetricComparison, bool) {
	p := domain.PairedMetricComparison{
		VariantName: candidate.VariantName, Revision: candidate.Revision, StepName: candidate.StepName, Metric: candidate.Metric,
		BaselineVariant: base.VariantName, BaselineRevision: base.Revision,
		CohortID: candidate.CohortID, ArmName: candidate.ArmName, GroupValues: candidate.GroupValues,
		BaselineArm: base.ArmName, BaselineGroupValues: base.GroupValues,
	}
	remaining := make(map[string]domain.CompareCellSummary, len(base.Cells))
	for _, cell := range base.Cells {
		remaining[cell.CellKey] = cell
	}
	var deltas []float64
	for _, c := range candidate.Cells {
		b, ok := remaining[c.CellKey]
		if !ok {
			p.UnpairedCandidateCells = append(p.UnpairedCandidateCells, c.CellKey)
			continue
		}
		delete(remaining, c.CellKey)
		delta := c.Mean - b.Mean
		if math.IsInf(delta, 0) {
			// Omitting just this cell would bias the paired summary.
			out.Limitations = append(out.Limitations, domain.CompareLimitation{
				Kind: domain.LimitationNullOrUndefinedMetric, VariantName: p.VariantName, CohortID: p.CohortID, ArmName: p.ArmName, GroupValues: p.GroupValues,
				StepName: p.StepName, Metric: p.Metric, CellKeys: []string{c.CellKey}, Message: fmt.Sprintf("%s paired delta exceeds float64 range for cell %s", p.Metric, c.CellKey),
			})
			return domain.PairedMetricComparison{}, false
		}
		deltas = append(deltas, delta)
		switch {
		case delta > 0:
			p.PositiveCount++
		case delta < 0:
			p.NegativeCount++
		default:
			p.ZeroCount++
		}
		p.Cells = append(p.Cells, domain.PairedCellDelta{
			CellKey: c.CellKey, MatrixVars: c.MatrixVars, CandidateValue: c.Mean, BaselineValue: b.Mean, Delta: delta,
			CandidateObservations: c.ObservationCount, BaselineObservations: b.ObservationCount,
			CandidateRunIDs: c.RunIDs, BaselineRunIDs: b.RunIDs, Repeated: c.Repeated || b.Repeated,
		})
	}
	p.UnpairedBaselineCells = slices.Sorted(maps.Keys(remaining))
	p.PairedCellCount = len(deltas)
	p.PairedMeanDelta, p.PairedStdDelta, p.MinDelta, p.MaxDelta = summarizeNumbers(deltas)
	limit := func(kind domain.CompareLimitationKind, keys []string, message string) {
		out.Limitations = append(out.Limitations, domain.CompareLimitation{
			Kind: kind, VariantName: p.VariantName, CohortID: p.CohortID, ArmName: p.ArmName, GroupValues: p.GroupValues,
			StepName: p.StepName, Metric: p.Metric, CellKeys: keys, Message: message,
		})
	}
	if !isFiniteFloat(p.PairedMeanDelta) || !isFiniteFloat(p.PairedStdDelta) {
		limit(domain.LimitationNullOrUndefinedMetric, nil, fmt.Sprintf("%s paired summary exceeds float64 range", p.Metric))
		return domain.PairedMetricComparison{}, false
	}
	if len(p.UnpairedCandidateCells)+len(p.UnpairedBaselineCells) > 0 {
		keys := append(slices.Clone(p.UnpairedCandidateCells), p.UnpairedBaselineCells...)
		slices.Sort(keys)
		limit(domain.LimitationUnpairedCells, keys, fmt.Sprintf("unpaired cells for %s in candidate %v and baseline %v", p.Metric, p.UnpairedCandidateCells, p.UnpairedBaselineCells))
	}
	if p.PairedCellCount > 0 && p.PairedCellCount < 3 {
		limit(domain.LimitationSmallSampleSize, nil, fmt.Sprintf("only %d paired cells for %s", p.PairedCellCount, p.Metric))
	}
	if p.PairedCellCount >= 2 {
		var drivers []string
		mean := p.PairedMeanDelta
		// Prefix and suffix sums avoid subtracting a dominant omitted value.
		denom := float64(p.PairedCellCount - 1)
		suffix := make([]float64, len(deltas)+1)
		scaledSuffix := make([]float64, len(deltas)+1)
		for i := len(deltas) - 1; i >= 0; i-- {
			suffix[i] = deltas[i] + suffix[i+1]
			scaledSuffix[i] = deltas[i]/denom + scaledSuffix[i+1]
		}
		var prefix, scaledPrefix float64
		for i, cell := range p.Cells {
			loo := (prefix + suffix[i+1]) / denom
			if !isFiniteFloat(loo) {
				loo = scaledPrefix + scaledSuffix[i+1]
			}
			prefix += cell.Delta
			scaledPrefix += cell.Delta / denom
			shift := loo - mean
			if !isFiniteFloat(loo) || !isFiniteFloat(shift) {
				limit(domain.LimitationNullOrUndefinedMetric, []string{cell.CellKey}, fmt.Sprintf("%s leave-one-out delta exceeds float64 range for cell %s", p.Metric, cell.CellKey))
				return domain.PairedMetricComparison{}, false
			}
			entry := domain.LeaveOneCellOutDelta{
				OmittedCellKey: cell.CellKey, OmittedMatrixVars: cell.MatrixVars, RemainingCellCount: p.PairedCellCount - 1,
				PairedMeanDelta: loo, DeltaShift: shift, EffectVanished: mean != 0 && math.Abs(loo) <= 1e-12,
				SignFlipped: (mean > 0 && loo < -1e-12) || (mean < 0 && loo > 1e-12),
			}
			p.LeaveOneOut = append(p.LeaveOneOut, entry)
			if entry.SignFlipped || entry.EffectVanished || (mean != 0 && math.Abs(loo) <= 0.1*math.Abs(mean)) {
				p.SingleCellDriven = true
				p.DriverCells = append(p.DriverCells, cell.CellKey)
				drivers = append(drivers, fmt.Sprintf("omitting %s leaves delta %g", cell.CellKey, loo))
			}
		}
		if p.SingleCellDriven {
			limit(domain.LimitationSingleCellDriven, p.DriverCells, strings.Join(drivers, ", "))
		}
	}
	return p, true
}

func isFiniteFloat(v float64) bool {
	return !math.IsInf(v, 0) && !math.IsNaN(v)
}

func assessSideEffects(row, baseline domain.CompareRow, paired map[string]domain.PairedMetricComparison, spec domain.PlanSpec, targets []string, grouped bool, flat *flatCache, out *domain.CompareInterpretation) {
	r := spec.Research
	target := len(targets) == 0 || slices.Contains(targets, row.StepName)
	metrics := map[string]bool{}
	criteria := map[string][]domain.PlanAcceptanceCriterion{}
	for _, name := range r.SideEffectMetrics {
		if target || row.Metrics[name].Count > 0 {
			metrics[name] = true
		}
	}
	for name, pair := range paired {
		if name != r.PrimaryMetric && math.Abs(pair.PairedMeanDelta) > 1e-12 {
			metrics[name] = true
		}
	}
	for _, c := range r.AcceptanceCriteria {
		if (c.StepName == "" && !target) || (c.StepName != "" && c.StepName != row.StepName) {
			continue
		}
		criteria[c.Metric] = append(criteria[c.Metric], c)
		if len(c.Condition) > 0 {
			metrics[c.Metric] = true
		}
	}
	for _, name := range slices.Sorted(maps.Keys(metrics)) {
		stat, pair := row.Metrics[name], paired[name]
		checks := criteria[name]
		if len(checks) == 0 {
			checks = []domain.PlanAcceptanceCriterion{{Metric: name}}
		}
		for _, c := range checks {
			a := domain.SideEffectAssessment{
				VariantName: row.VariantName, CohortID: row.CohortID, ArmName: row.ArmName, GroupValues: row.GroupValues,
				Revision: row.Revision, StepName: row.StepName, Metric: name, DeclaredSideEffect: slices.Contains(r.SideEffectMetrics, name), RequiredCondition: c.Condition,
				PairedCellCount: pair.PairedCellCount, Status: "ok", Message: fmt.Sprintf("%s mean %g", name, stat.Mean),
			}
			if pair.PairedCellCount > 0 {
				a.PairedMeanDelta = &pair.PairedMeanDelta
				a.Message = fmt.Sprintf("%s paired mean delta %g", name, pair.PairedMeanDelta)
			}
			if len(c.Condition) > 0 && stat.Count > 0 {
				contributors := []domain.CompareMetricStat{stat}
				if base := baseline.Metrics[name]; base.Count > 0 {
					// Absolute criteria need only the candidate, but a known mismatch
					// invalidates any regression inferred from the paired delta.
					status, _ := checkConditions(c, []domain.CompareMetricStat{base}, flat)
					if c.AgainstBaseline || status == "mismatch" {
						contributors = append(contributors, base)
					}
				}
				a.ConditionStatus, a.ObservedConditions = checkConditions(c, contributors, flat)
			}
			var kind domain.CompareLimitationKind
			switch {
			case stat.Count == 0:
				a.Status, a.Message = "undefined", fmt.Sprintf("%s has no finite observations", name)
			case a.ConditionStatus == "mismatch":
				kind, a.Status = domain.LimitationOperatingPointMismatch, "condition_mismatch"
				a.Message = conditionMessage(c, a.ConditionStatus, a.ObservedConditions)
			case a.ConditionStatus == "unverified":
				kind, a.Status = domain.LimitationOperatingPointUnverified, "unverified"
				a.Message = conditionMessage(c, a.ConditionStatus, a.ObservedConditions)
			case c.AgainstBaseline && grouped:
				// A group-by sweep judges no against_baseline threshold, but a declared side effect can still worsen.
				if a.DeclaredSideEffect && pair.PairedCellCount > 0 && worsened(name, c.Comparator, pair.PairedMeanDelta) {
					kind, a.Status = domain.LimitationSideEffectRegression, "regressed"
					a.Message = fmt.Sprintf("%s worsened by %.6g across paired cells", name, pair.PairedMeanDelta)
				} else {
					a.Status, a.Message = "unverified", fmt.Sprintf("%s: an exploratory group-by sweep has no pre-declared baseline, so against_baseline acceptance stays unverified", name)
				}
			case c.AgainstBaseline && pair.PairedCellCount == 0:
				a.Status, a.Message = "unverified", fmt.Sprintf("%s has no paired baseline observations", name)
			default:
				value := stat.Mean
				if c.AgainstBaseline {
					value = pair.PairedMeanDelta
				}
				if c.Comparator.Valid() && !meetsThreshold(c, value) {
					if c.AgainstBaseline || (pair.PairedCellCount > 0 && worsened(name, c.Comparator, pair.PairedMeanDelta)) {
						kind, a.Status = domain.LimitationSideEffectRegression, "regressed"
						a.Message = fmt.Sprintf("%s value %.6g fails %s %.6g", name, value, c.Comparator, c.Threshold)
					} else {
						a.Status = "threshold_failed"
						if pair.PairedCellCount > 0 {
							a.Message = fmt.Sprintf("%s absolute value %.6g fails %s %.6g (paired delta %+.6g vs baseline; not a regression)", name, value, c.Comparator, c.Threshold, pair.PairedMeanDelta)
						} else {
							a.Message = fmt.Sprintf("%s absolute value %.6g fails %s %.6g", name, value, c.Comparator, c.Threshold)
						}
					}
				} else if a.DeclaredSideEffect && pair.PairedCellCount > 0 && worsened(name, c.Comparator, pair.PairedMeanDelta) {
					kind, a.Status = domain.LimitationSideEffectRegression, "regressed"
					a.Message = fmt.Sprintf("%s worsened by %.6g across paired cells", name, pair.PairedMeanDelta)
				}
			}
			out.SideEffects = append(out.SideEffects, a)
			if kind != "" {
				out.Limitations = append(out.Limitations, domain.CompareLimitation{
					Kind: kind, VariantName: row.VariantName, CohortID: row.CohortID, ArmName: row.ArmName, GroupValues: row.GroupValues,
					StepName: row.StepName, Metric: name, Message: a.Message,
				})
			}
		}
	}
}

// Use the declared direction first. Without one, only infer direction for
// metrics with a known polarity. An arbitrary delta need not be a regression.
func worsened(name string, comparator domain.MetricComparator, delta float64) bool {
	switch comparator {
	case domain.MetricComparatorLT, domain.MetricComparatorLTE:
		return delta > 1e-12
	case domain.MetricComparatorGT, domain.MetricComparatorGTE:
		return delta < -1e-12
	case domain.MetricComparatorEQ:
		return false
	}
	switch strings.ToLower(name) {
	case "fpr", "false_positive_rate", "loss", "error", "error_rate", "latency", "latency_ms":
		return delta > 1e-12
	case "accuracy", "precision", "recall", "f1", "map", "map@0.5":
		return delta < -1e-12
	}
	return false
}
