package domain

import "slices"

// EvidenceStatus states whether a judgment is bound to frozen compare evidence.
type EvidenceStatus string

const (
	EvidenceStatusRecorded   EvidenceStatus = "recorded"
	EvidenceStatusUnrecorded EvidenceStatus = "unrecorded"
)

func (s EvidenceStatus) Valid() bool {
	return s == EvidenceStatusRecorded || s == EvidenceStatusUnrecorded
}

// CompareQuery identifies the comparison scope and options used to compute an evidence snapshot.
type CompareQuery struct {
	Experiment      string         `json:"experiment,omitempty"`
	PlanID          string         `json:"plan_id,omitempty"`
	BaselineVariant string         `json:"baseline_variant,omitempty"`
	StepName        string         `json:"step_name,omitempty"`
	AllRevisions    bool           `json:"all_revisions,omitempty"`
	Mode            string         `json:"mode,omitempty"`
	GroupBy         []string       `json:"group_by,omitempty"`
	BaselineArm     string         `json:"baseline_arm,omitempty"`
	BaselineValue   map[string]any `json:"baseline_value,omitempty"`
	IncludeArchived bool           `json:"include_archived,omitempty"`
}

// Equal reports whether two queries select the same comparison. GroupBy compares as a set
// in sorted order, and BaselineValue compares by canonical JSON with normalized numbers.
// Nil and empty GroupBy or BaselineValue are equal.
func (q CompareQuery) Equal(other CompareQuery) bool {
	if q.Experiment != other.Experiment || q.PlanID != other.PlanID || q.BaselineVariant != other.BaselineVariant ||
		q.StepName != other.StepName || q.AllRevisions != other.AllRevisions || q.Mode != other.Mode ||
		q.BaselineArm != other.BaselineArm || q.IncludeArchived != other.IncludeArchived {
		return false
	}
	left, right := slices.Clone(q.GroupBy), slices.Clone(other.GroupBy)
	slices.Sort(left)
	slices.Sort(right)
	if !slices.Equal(left, right) {
		return false
	}
	if len(q.BaselineValue) == 0 || len(other.BaselineValue) == 0 {
		return len(q.BaselineValue) == len(other.BaselineValue)
	}
	leftValue, leftErr := normalizedVarsJSON(q.BaselineValue)
	rightValue, rightErr := normalizedVarsJSON(other.BaselineValue)
	return leftErr == nil && rightErr == nil && leftValue == rightValue
}

// normalizedVarsJSON encodes a decoded copy of vars so number normalization never mutates the input.
func normalizedVarsJSON(vars map[string]any) (string, error) {
	data, err := CanonicalJSON(vars)
	if err != nil {
		return "", err
	}
	var decoded map[string]any
	if err := UnmarshalJSONNumbers(data, &decoded); err != nil {
		return "", err
	}
	data, err = CanonicalJSON(decoded)
	return string(data), err
}

// CompareEvidenceRow freezes one (variant, revision, step) entry from a comparison report.
type CompareEvidenceRow struct {
	VariantID      string                       `json:"variant_id"`
	VariantName    string                       `json:"variant_name"`
	CohortID       string                       `json:"cohort_id,omitempty"`
	ArmName        string                       `json:"arm_name,omitempty"`
	ArmVars        map[string]any               `json:"arm_vars,omitempty"`
	GroupValues    map[string]any               `json:"group_values,omitempty"`
	StepName       string                       `json:"step_name,omitempty"`
	Revision       int                          `json:"revision"`
	SnapshotCommit string                       `json:"snapshot_commit,omitempty"`
	CodeTreeHash   string                       `json:"code_tree_hash,omitempty"`
	SucceededCount int                          `json:"succeeded_count"`
	FailedCount    int                          `json:"failed_count,omitempty"`
	ActiveCount    int                          `json:"active_count,omitempty"`
	RunIDs         []string                     `json:"run_ids,omitempty"`
	FailedRunIDs   []string                     `json:"failed_run_ids,omitempty"`
	ActiveRunIDs   []string                     `json:"active_run_ids,omitempty"`
	Metrics        map[string]CompareMetricStat `json:"metrics,omitempty"`
}

// CompareEvidenceObservation freezes one run's measurement conditions in cmp:v2 evidence.
type CompareEvidenceObservation struct {
	PlanID        string         `json:"plan_id,omitempty"`
	SlotID        string         `json:"slot_id,omitempty"`
	RunID         string         `json:"run_id"`
	CohortID      string         `json:"cohort_id,omitempty"`
	ArmName       string         `json:"arm_name,omitempty"`
	MatrixVars    map[string]any `json:"matrix_vars,omitempty"`
	CellKey       string         `json:"cell_key"`
	Status        RunStatus      `json:"status"`
	MetricsDigest string         `json:"metrics_digest"`
	ConfigState   string         `json:"config_state"`
	ConfigDigest  string         `json:"config_digest,omitempty"`
}

// CompareEvidence is the immutable, canonical evidence snapshot bound to a recorded conclusion.
// Version and the fields after Warnings appear only in cmp:v2 evidence.
type CompareEvidence struct {
	EvidenceID         string                       `json:"evidence_id"`
	Version            int                          `json:"version,omitempty"`
	Query              CompareQuery                 `json:"query"`
	MetricNames        []string                     `json:"metric_names,omitempty"`
	Cohorts            []CompareCohort              `json:"cohorts,omitempty"`
	Rows               []CompareEvidenceRow         `json:"rows"`
	Observations       []CompareEvidenceObservation `json:"observations,omitempty"`
	Warnings           []CompareDriftWarning        `json:"warnings,omitempty"`
	ResearchDigest     string                       `json:"research_digest,omitempty"`
	DesignVerification *PlanDesignVerification      `json:"design_verification,omitempty"`
	Interpretation     *CompareInterpretation       `json:"interpretation,omitempty"`
}

// EvidenceChange describes one difference between expected and current compare evidence.
type EvidenceChange struct {
	Kind        string         `json:"kind"`
	VariantName string         `json:"variant_name,omitempty"`
	CohortID    string         `json:"cohort_id,omitempty"`
	ArmName     string         `json:"arm_name,omitempty"`
	GroupValues map[string]any `json:"group_values,omitempty"`
	StepName    string         `json:"step_name,omitempty"`
	Detail      string         `json:"detail"`
	RunIDs      []string       `json:"run_ids,omitempty"`
}

// EvidenceChangeSummary summarizes why an evidence-bound conclusion was rejected as stale.
type EvidenceChangeSummary struct {
	ExpectedEvidenceID string           `json:"expected_evidence_id"`
	CurrentEvidenceID  string           `json:"current_evidence_id"`
	Changes            []EvidenceChange `json:"changes,omitempty"`
}
