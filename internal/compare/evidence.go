package compare

import (
	"cmp"
	"crypto/sha256"
	"fmt"
	"maps"
	"reflect"
	"slices"
	"strings"

	"github.com/ennes323/perilea/internal/domain"
)

// buildEvidenceV1 hashes include_archived only when it is set, so other evidence keeps its ID.
func buildEvidenceV1(report domain.CompareReport, includeArchived bool) domain.CompareEvidence {
	if len(report.Rows) == 0 {
		return domain.CompareEvidence{}
	}
	data, id, err := canonicalEvidence(report, includeArchived)
	if err != nil {
		return domain.CompareEvidence{}
	}
	// Decode the hashed bytes to detach nested matrix variables and baseline pointers.
	var evidence domain.CompareEvidence
	if err := domain.UnmarshalJSONNumbers(data, &evidence); err != nil {
		panic(err)
	}
	evidence.EvidenceID = id
	return evidence
}

// canonicalEvidence returns the hashed bytes of a report's evidence and their ID.
func canonicalEvidence(report domain.CompareReport, includeArchived bool) ([]byte, string, error) {
	payload := struct {
		Query       domain.CompareQuery          `json:"query"`
		MetricNames []string                     `json:"metric_names,omitempty"`
		Rows        []domain.CompareEvidenceRow  `json:"rows"`
		Warnings    []domain.CompareDriftWarning `json:"warnings,omitempty"`
	}{
		Query: domain.CompareQuery{
			Experiment: report.Experiment, PlanID: report.PlanID, BaselineVariant: report.BaselineVariant,
			StepName: report.StepName, AllRevisions: report.AllRevisions, IncludeArchived: includeArchived,
		},
		MetricNames: sortedStrings(report.MetricNames),
	}
	// Keep the original cmp:v1 row sort independent of report order.
	payload.Rows = evidenceRows(report.Rows)
	slices.SortFunc(payload.Rows, compareRows)
	payload.Warnings = evidenceWarnings(report.Warnings)
	data, err := domain.CanonicalJSON(payload)
	if err != nil {
		return nil, "", err
	}
	return data, fmt.Sprintf("cmp:v1:%x", sha256.Sum256(data)), nil
}

func sortedStrings(ids []string) []string {
	out := slices.Clone(ids)
	slices.Sort(out)
	return out
}

// evidenceRows freezes report rows in input order without their latest-revision marker.
func evidenceRows(rows []domain.CompareRow) []domain.CompareEvidenceRow {
	out := make([]domain.CompareEvidenceRow, 0, len(rows))
	for _, r := range rows {
		metrics := maps.Clone(r.Metrics)
		for name, stat := range metrics {
			stat.Values = slices.Clone(stat.Values)
			slices.SortFunc(stat.Values, compareValues)
			metrics[name] = stat
		}
		out = append(out, domain.CompareEvidenceRow{
			VariantID: r.VariantID, VariantName: r.VariantName, CohortID: r.CohortID, ArmName: r.ArmName, ArmVars: r.ArmVars, GroupValues: r.GroupValues,
			StepName: r.StepName, Revision: r.Revision, SnapshotCommit: r.SnapshotCommit, CodeTreeHash: r.CodeTreeHash,
			SucceededCount: r.SucceededCount, FailedCount: r.FailedCount, ActiveCount: r.ActiveCount,
			RunIDs: sortedStrings(r.RunIDs), FailedRunIDs: sortedStrings(r.FailedRunIDs), ActiveRunIDs: sortedStrings(r.ActiveRunIDs), Metrics: metrics,
		})
	}
	return out
}

func evidenceWarnings(warnings []domain.CompareDriftWarning) []domain.CompareDriftWarning {
	out := slices.Clone(warnings)
	for i, w := range out {
		out[i].RunIDs = sortedStrings(w.RunIDs)
	}
	slices.SortFunc(out, compareWarnings)
	return out
}

func compareRows(a, b domain.CompareEvidenceRow) int {
	key := func(r domain.CompareEvidenceRow) rowKey {
		return rowKey{cohortID: r.CohortID, armName: r.ArmName, groupKey: domain.CanonicalGroupValuesKey(r.GroupValues),
			variantName: r.VariantName, revision: r.Revision, stepName: r.StepName, variantID: r.VariantID}
	}
	return compareRowKeys(key(a), key(b))
}

// v2Payload is the hashed cmp:v2 evidence: CompareEvidence without its evidence_id.
type v2Payload struct {
	Version            int                                 `json:"version,omitempty"`
	Query              domain.CompareQuery                 `json:"query"`
	MetricNames        []string                            `json:"metric_names,omitempty"`
	Cohorts            []domain.CompareCohort              `json:"cohorts,omitempty"`
	Rows               []domain.CompareEvidenceRow         `json:"rows"`
	Observations       []domain.CompareEvidenceObservation `json:"observations,omitempty"`
	Warnings           []domain.CompareDriftWarning        `json:"warnings,omitempty"`
	ResearchDigest     string                              `json:"research_digest,omitempty"`
	DesignVerification *domain.PlanDesignVerification      `json:"design_verification,omitempty"`
	Interpretation     *domain.CompareInterpretation       `json:"interpretation,omitempty"`
}

// buildEvidenceV2 freezes a Named Arm, grouped, or partitioned comparison, its run
// conditions, and its verification. It never hashes latest revisions, paths, or times.
func buildEvidenceV2(report domain.CompareReport, query domain.CompareQuery, observations []Observation, researchDigest string, dv *domain.PlanDesignVerification) (domain.CompareEvidence, error) {
	payload := v2Payload{
		Version: 2, Query: query, MetricNames: sortedStrings(report.MetricNames), Cohorts: slices.Clone(report.Cohorts),
		Rows: evidenceRows(report.Rows), Observations: evidenceObservations(observations), Warnings: evidenceWarnings(report.Warnings),
		ResearchDigest: researchDigest, DesignVerification: normalizedVerification(dv), Interpretation: report.Interpretation,
	}
	slices.SortFunc(payload.Cohorts, func(a, b domain.CompareCohort) int { return cmp.Compare(a.CohortID, b.CohortID) })
	data, err := domain.CanonicalJSON(payload)
	if err != nil {
		return domain.CompareEvidence{}, err
	}
	var evidence domain.CompareEvidence
	if err := domain.UnmarshalJSONNumbers(data, &evidence); err != nil {
		return domain.CompareEvidence{}, err
	}
	evidence.EvidenceID = fmt.Sprintf("cmp:v2:%x", sha256.Sum256(data))
	return evidence, nil
}

// configStateRank prefers the most informative copy of an observation that two inputs share.
var configStateRank = map[string]int{"reported": 3, "invalid": 2, "missing": 1}

func evidenceObservations(observations []Observation) []domain.CompareEvidenceObservation {
	out := make([]domain.CompareEvidenceObservation, 0, len(observations))
	for _, o := range observations {
		out = append(out, domain.CompareEvidenceObservation{
			PlanID: o.PlanID, SlotID: o.SlotID, RunID: o.Run.ID, CohortID: o.CohortID, ArmName: o.ArmName,
			MatrixVars: o.MatrixVars, CellKey: cellKey(o.MatrixVars), Status: o.Run.Status,
			MetricsDigest: o.MetricsDigest, ConfigState: o.ConfigState, ConfigDigest: o.ConfigDigest,
		})
	}
	slices.SortFunc(out, func(a, b domain.CompareEvidenceObservation) int {
		return cmp.Or(cmp.Compare(a.PlanID, b.PlanID), cmp.Compare(a.SlotID, b.SlotID), cmp.Compare(a.RunID, b.RunID),
			cmp.Compare(configStateRank[b.ConfigState], configStateRank[a.ConfigState]), cmp.Compare(a.CohortID, b.CohortID),
			cmp.Compare(a.ArmName, b.ArmName), cmp.Compare(a.ConfigDigest, b.ConfigDigest), cmp.Compare(a.MetricsDigest, b.MetricsDigest))
	})
	return slices.CompactFunc(out, func(a, b domain.CompareEvidenceObservation) bool {
		return a.PlanID == b.PlanID && a.SlotID == b.SlotID && a.RunID == b.RunID
	})
}

// normalizedVerification orders a verification's lists so equal checks hash equally, without full configs.
func normalizedVerification(v *domain.PlanDesignVerification) *domain.PlanDesignVerification {
	if v == nil {
		return nil
	}
	out := *v
	out.Findings = slices.Clone(v.Findings)
	slices.SortStableFunc(out.Findings, func(a, b domain.DesignFinding) int {
		return cmp.Or(cmp.Compare(a.Phase, b.Phase), cmp.Compare(a.Kind, b.Kind), cmp.Compare(a.VariantName, b.VariantName), cmp.Compare(a.ArmName, b.ArmName),
			cmp.Compare(domain.CanonicalGroupValuesKey(a.GroupValues), domain.CanonicalGroupValuesKey(b.GroupValues)), cmp.Compare(a.StepName, b.StepName),
			cmp.Compare(a.RunID, b.RunID), cmp.Compare(a.Key, b.Key), cmp.Compare(a.Expected, b.Expected), cmp.Compare(a.Observed, b.Observed), cmp.Compare(a.Message, b.Message))
	})
	out.Observations = slices.Clone(v.Observations)
	for i := range out.Observations {
		// Observation config digests already freeze each run's config.
		out.Observations[i].ObservedConfig = nil
	}
	slices.SortStableFunc(out.Observations, func(a, b domain.RunDesignObservation) int {
		return cmp.Or(cmp.Compare(a.VariantName, b.VariantName), cmp.Compare(a.ArmName, b.ArmName),
			cmp.Compare(domain.CanonicalGroupValuesKey(a.GroupValues), domain.CanonicalGroupValuesKey(b.GroupValues)),
			cmp.Compare(a.StepName, b.StepName), cmp.Compare(a.RunID, b.RunID))
	})
	out.AcceptanceResults = slices.Clone(v.AcceptanceResults)
	slices.SortStableFunc(out.AcceptanceResults, func(a, b domain.AcceptanceResult) int {
		return cmp.Or(cmp.Compare(a.Criterion.Metric, b.Criterion.Metric), cmp.Compare(a.Criterion.StepName, b.Criterion.StepName),
			cmp.Compare(a.VariantName, b.VariantName), cmp.Compare(a.ArmName, b.ArmName),
			cmp.Compare(domain.CanonicalGroupValuesKey(a.GroupValues), domain.CanonicalGroupValuesKey(b.GroupValues)))
	})
	return &out
}

// unmatched returns the two sorted inputs minus their common entries, including multiplicity.
func unmatched[T any](left, right []T, compare func(T, T) int) (removed, added []T) {
	for len(left) > 0 && len(right) > 0 {
		switch c := compare(left[0], right[0]); {
		case c < 0:
			removed = append(removed, left[0])
			left = left[1:]
		case c > 0:
			added = append(added, right[0])
			right = right[1:]
		default:
			left, right = left[1:], right[1:]
		}
	}
	return append(removed, left...), append(added, right...)
}

func evidenceRowLabel(r domain.CompareEvidenceRow) string {
	return identityLabel(r.CohortID, r.ArmName, r.GroupValues, r.VariantName, r.Revision)
}

// sameRowSlot matches a row across revisions and code variants by its other identity fields.
func sameRowSlot(a, b domain.CompareEvidenceRow) bool {
	sameVariant := a.VariantID != "" && a.VariantID == b.VariantID || a.VariantName == b.VariantName
	return sameVariant && a.CohortID == b.CohortID && a.ArmName == b.ArmName && a.StepName == b.StepName &&
		domain.CanonicalGroupValuesKey(a.GroupValues) == domain.CanonicalGroupValuesKey(b.GroupValues)
}

// DiffEvidence compares two canonical snapshots, matching shared revisions first.
// It also reports cmp:v2 cohort, run condition, config, research, and verification changes.
func DiffEvidence(expected, current domain.CompareEvidence) domain.EvidenceChangeSummary {
	s := domain.EvidenceChangeSummary{ExpectedEvidenceID: expected.EvidenceID, CurrentEvidenceID: current.EvidenceID}
	if expected.Version != current.Version {
		s.Changes = append(s.Changes, domain.EvidenceChange{Kind: "version_changed", Detail: fmt.Sprintf("evidence version %d -> %d", max(expected.Version, 1), max(current.Version, 1))})
	}
	if !expected.Query.Equal(current.Query) {
		s.Changes = append(s.Changes, domain.EvidenceChange{Kind: "query_changed", Detail: "comparison query changed"})
	}
	if !slices.Equal(expected.MetricNames, current.MetricNames) {
		s.Changes = append(s.Changes, domain.EvidenceChange{Kind: "metric_names_changed", Detail: "metric names changed"})
	}
	diffCohorts(&s, expected.Cohorts, current.Cohorts)
	// A stale-evidence caller can supply current display names on rows
	// still in their original canonical order. Match immutable identities
	// first and use the current label only when rendering a change.
	key := func(r domain.CompareEvidenceRow) rowKey {
		k := rowKey{cohortID: r.CohortID, armName: r.ArmName, groupKey: domain.CanonicalGroupValuesKey(r.GroupValues),
			revision: r.Revision, stepName: r.StepName, variantID: r.VariantID}
		if r.VariantID == "" {
			k.variantName = r.VariantName
		}
		return k
	}
	byKey := make(map[rowKey]int, len(current.Rows))
	matched := make([]bool, len(current.Rows))
	for i, r := range current.Rows {
		byKey[key(r)] = i
	}
	var removed, added []domain.CompareEvidenceRow
	for _, old := range expected.Rows {
		if i, ok := byKey[key(old)]; ok && !matched[i] {
			matched[i] = true
			diffRow(&s, old, current.Rows[i])
		} else {
			removed = append(removed, old)
		}
	}
	for i, r := range current.Rows {
		if !matched[i] {
			added = append(added, r)
		}
	}
	for _, old := range removed {
		i := slices.IndexFunc(added, func(r domain.CompareEvidenceRow) bool { return sameRowSlot(r, old) })
		if i >= 0 {
			diffRow(&s, old, added[i])
			added = slices.Delete(added, i, i+1)
		} else {
			s.Changes = append(s.Changes, rowChange(old, "row_removed", "removed row "+evidenceRowLabel(old)))
		}
	}
	for _, r := range added {
		s.Changes = append(s.Changes, rowChange(r, "row_added", "added row "+evidenceRowLabel(r)))
	}
	diffObservations(&s, expected.Observations, current.Observations)
	// Warnings have no variant ID. Restore their merge order on a copy
	// when the caller has replaced names in an already sorted snapshot.
	ordered := func(ws []domain.CompareDriftWarning) []domain.CompareDriftWarning {
		if !slices.IsSortedFunc(ws, compareWarnings) {
			ws = slices.Clone(ws)
			slices.SortFunc(ws, compareWarnings)
		}
		return ws
	}
	gone, newWarnings := unmatched(ordered(expected.Warnings), ordered(current.Warnings), compareWarnings)
	warnings := func(action string, ws []domain.CompareDriftWarning) {
		for _, w := range ws {
			detail := action + " warning " + w.Kind
			if w.VariantName != "" {
				detail += " (" + w.VariantName + ")"
			}
			s.Changes = append(s.Changes, domain.EvidenceChange{Kind: "warning_" + action, VariantName: w.VariantName, Detail: detail + " " + w.Message, RunIDs: slices.Clone(w.RunIDs)})
		}
	}
	warnings("removed", gone)
	warnings("added", newWarnings)
	if expected.ResearchDigest != current.ResearchDigest {
		s.Changes = append(s.Changes, domain.EvidenceChange{Kind: "research_changed", Detail: "plan research changed"})
	}
	if !reflect.DeepEqual(expected.DesignVerification, current.DesignVerification) {
		s.Changes = append(s.Changes, domain.EvidenceChange{Kind: "design_verification_changed", Detail: "design verification changed"})
	}
	// Interpretation follows from the rest, so it only explains an otherwise unexplained change.
	if len(s.Changes) == 0 && !reflect.DeepEqual(expected.Interpretation, current.Interpretation) {
		s.Changes = append(s.Changes, domain.EvidenceChange{Kind: "interpretation_changed", Detail: "comparison interpretation changed"})
	}
	return s
}

func rowChange(r domain.CompareEvidenceRow, kind, detail string, ids ...string) domain.EvidenceChange {
	return domain.EvidenceChange{Kind: kind, VariantName: r.VariantName, CohortID: r.CohortID, ArmName: r.ArmName,
		GroupValues: r.GroupValues, StepName: r.StepName, Detail: detail, RunIDs: ids}
}

func diffCohorts(s *domain.EvidenceChangeSummary, expected, current []domain.CompareCohort) {
	byID := make(map[string]domain.CompareCohort, len(current))
	for _, c := range current {
		byID[c.CohortID] = c
	}
	for _, old := range expected {
		now, ok := byID[old.CohortID]
		delete(byID, old.CohortID)
		switch {
		case !ok:
			s.Changes = append(s.Changes, domain.EvidenceChange{Kind: "cohort_changed", CohortID: old.CohortID, Detail: "removed cohort " + old.CohortID})
		case !reflect.DeepEqual(old, now):
			s.Changes = append(s.Changes, domain.EvidenceChange{Kind: "cohort_changed", CohortID: old.CohortID, Detail: "cohort " + old.CohortID + " changed"})
		}
	}
	for _, id := range slices.Sorted(maps.Keys(byID)) {
		s.Changes = append(s.Changes, domain.EvidenceChange{Kind: "cohort_changed", CohortID: id, Detail: "added cohort " + id})
	}
}

// diffObservations reports changed run conditions and configs of the runs that both snapshots observed.
func diffObservations(s *domain.EvidenceChangeSummary, expected, current []domain.CompareEvidenceObservation) {
	type key struct{ plan, slot, run string }
	byKey := make(map[key]domain.CompareEvidenceObservation, len(current))
	for _, o := range current {
		byKey[key{o.PlanID, o.SlotID, o.RunID}] = o
	}
	for _, old := range expected {
		now, ok := byKey[key{old.PlanID, old.SlotID, old.RunID}]
		if !ok {
			continue
		}
		change := func(kind, detail string) {
			s.Changes = append(s.Changes, domain.EvidenceChange{Kind: kind, CohortID: now.CohortID, ArmName: now.ArmName, Detail: detail, RunIDs: []string{now.RunID}})
		}
		if old.Status != now.Status {
			change("run_status_changed", fmt.Sprintf("run %s status %s -> %s", now.RunID, old.Status, now.Status))
		}
		if old.MetricsDigest != now.MetricsDigest {
			change("condition_changed", "run "+now.RunID+" metrics or measurement conditions changed")
		}
		if old.ConfigState != now.ConfigState || old.ConfigDigest != now.ConfigDigest {
			change("config_changed", fmt.Sprintf("run %s config %s -> %s", now.RunID, configLabel(old), configLabel(now)))
		}
	}
}

func configLabel(o domain.CompareEvidenceObservation) string {
	if o.ConfigDigest == "" {
		return o.ConfigState
	}
	return o.ConfigState + ":" + o.ConfigDigest[:min(12, len(o.ConfigDigest))]
}

func diffRow(s *domain.EvidenceChangeSummary, old, now domain.CompareEvidenceRow) {
	add := func(kind, detail string, ids ...string) {
		s.Changes = append(s.Changes, rowChange(now, kind, detail, ids...))
	}
	label := evidenceRowLabel(now)
	if old.Revision != now.Revision {
		add("revision_changed", evidenceRowLabel(old)+" -> "+label)
	}
	if old.VariantID != now.VariantID {
		add("variant_changed", label+" variant "+old.VariantID+" -> "+now.VariantID)
	}
	if old.CodeTreeHash != now.CodeTreeHash {
		add("code_tree_changed", label+" code tree "+old.CodeTreeHash+" -> "+now.CodeTreeHash)
	}
	if old.SnapshotCommit != now.SnapshotCommit {
		add("commit_changed", label+" commit "+old.SnapshotCommit+" -> "+now.SnapshotCommit)
	}
	for _, group := range []struct {
		status        string
		before, after []string
	}{
		{"succeeded", old.RunIDs, now.RunIDs},
		{"failed", old.FailedRunIDs, now.FailedRunIDs},
		{"active", old.ActiveRunIDs, now.ActiveRunIDs},
	} {
		gone, fresh := unmatched(group.before, group.after, strings.Compare)
		prefix := label + " " + group.status + " runs "
		if len(gone) > 0 && len(gone) == len(fresh) {
			add(group.status+"_runs_replaced", prefix+"replaced "+strings.Join(gone, ", ")+" -> "+strings.Join(fresh, ", "), append(gone, fresh...)...)
			continue
		}
		if len(gone) > 0 {
			add(group.status+"_runs_removed", prefix+"removed "+strings.Join(gone, ", "), gone...)
		}
		if len(fresh) > 0 {
			add(group.status+"_runs_added", prefix+"added "+strings.Join(fresh, ", "), fresh...)
		}
	}
	names := slices.AppendSeq(slices.Collect(maps.Keys(old.Metrics)), maps.Keys(now.Metrics))
	slices.Sort(names)
	for _, name := range slices.Compact(names) {
		a, okA := old.Metrics[name]
		b, okB := now.Metrics[name]
		if okA != okB || !reflect.DeepEqual(a, b) {
			add("metric_changed", label+" metric "+name+" changed")
		}
	}
}

// FormatEvidenceChanges renders the changes for a stale-evidence conflict.
func FormatEvidenceChanges(summary domain.EvidenceChangeSummary) string {
	var parts []string
	for _, c := range summary.Changes {
		detail := c.Detail
		if c.StepName != "" {
			detail += " (step " + c.StepName + ")"
		}
		if strings.HasPrefix(c.Kind, "warning_") && len(c.RunIDs) > 0 {
			detail += " [runs " + strings.Join(c.RunIDs, ", ") + "]"
		}
		parts = append(parts, detail)
	}
	return strings.Join(parts, "; ")
}
