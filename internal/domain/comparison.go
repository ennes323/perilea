package domain

// CompareSeedValue holds a single run's numeric metric value for one matrix cell.
type CompareSeedValue struct {
	RunID      string         `json:"run_id"`
	CellKey    string         `json:"cell_key"`
	MatrixVars map[string]any `json:"matrix_vars,omitempty"`
	Value      float64        `json:"value"`
}

// CompareMetricStat summarizes one metric across seeds/cells for a (variant, revision).
type CompareMetricStat struct {
	Metric      string             `json:"metric"`
	Count       int                `json:"count"`
	Mean        float64            `json:"mean"`
	Std         float64            `json:"std"`
	Min         float64            `json:"min"`
	Max         float64            `json:"max"`
	Delta       *float64           `json:"delta,omitempty"`
	RelDeltaPct *float64           `json:"rel_delta_pct,omitempty"`
	Values      []CompareSeedValue `json:"values,omitempty"`
}

// CompareRow summarizes one variant and revision, optionally for one step.
// Named Arm and grouped rows also carry their cohort, arm, and group identity.
type CompareRow struct {
	VariantID      string                       `json:"variant_id"`
	VariantName    string                       `json:"variant_name"`
	CohortID       string                       `json:"cohort_id,omitempty"`
	ArmName        string                       `json:"arm_name,omitempty"`
	ArmVars        map[string]any               `json:"arm_vars,omitempty"`
	GroupValues    map[string]any               `json:"group_values,omitempty"`
	ResidualAxes   []string                     `json:"residual_axes,omitempty"`
	StepName       string                       `json:"step_name,omitempty"`
	Revision       int                          `json:"revision"`
	LatestRevision int                          `json:"latest_revision"`
	SnapshotCommit string                       `json:"snapshot_commit,omitempty"`
	CodeTreeHash   string                       `json:"code_tree_hash,omitempty"`
	SucceededCount int                          `json:"succeeded_count"`
	FailedCount    int                          `json:"failed_count,omitempty"`
	ActiveCount    int                          `json:"active_count,omitempty"`
	RunIDs         []string                     `json:"run_ids,omitempty"`
	FailedRunIDs   []string                     `json:"failed_run_ids,omitempty"`
	ActiveRunIDs   []string                     `json:"active_run_ids,omitempty"`
	Metrics        map[string]CompareMetricStat `json:"metrics"`
}

// CompareDriftWarning records a reproducibility or comparability warning across compared runs.
type CompareDriftWarning struct {
	Kind        string   `json:"kind"`
	VariantName string   `json:"variant_name,omitempty"`
	Message     string   `json:"message"`
	RunIDs      []string `json:"run_ids,omitempty"`
}

// CompareReport is the structured Variant x Seed aggregation output for CLI and MCP.
type CompareReport struct {
	Experiment         string                  `json:"experiment"`
	PlanID             string                  `json:"plan_id,omitempty"`
	BaselineVariant    string                  `json:"baseline_variant,omitempty"`
	StepName           string                  `json:"step_name,omitempty"`
	AllRevisions       bool                    `json:"all_revisions"`
	Mode               string                  `json:"mode,omitempty"`
	GroupBy            []string                `json:"group_by,omitempty"`
	BaselineArm        string                  `json:"baseline_arm,omitempty"`
	BaselineValue      map[string]any          `json:"baseline_value,omitempty"`
	ResidualAxes       []string                `json:"residual_axes,omitempty"`
	EvidenceID         string                  `json:"evidence_id,omitempty"`
	MetricNames        []string                `json:"metric_names"`
	Cohorts            []CompareCohort         `json:"cohorts,omitempty"`
	Rows               []CompareRow            `json:"rows"`
	Warnings           []CompareDriftWarning   `json:"warnings,omitempty"`
	Interpretation     *CompareInterpretation  `json:"interpretation,omitempty"`
	DesignVerification *PlanDesignVerification `json:"design_verification,omitempty"`
	CurrentNames       *CurrentNames           `json:"current_names,omitempty"`
}

// CompareCohortKind distinguishes the partitions of an experiment-wide comparison.
type CompareCohortKind string

const (
	CompareCohortPlan     CompareCohortKind = "plan"
	CompareCohortGeneral  CompareCohortKind = "general"
	CompareCohortNamedArm CompareCohortKind = "named_arm"
	CompareCohortSweep    CompareCohortKind = "sweep"
)

// CompareCohortArm describes one Named Arm of a cohort: its label, code Variant, vars, and extra argv.
type CompareCohortArm struct {
	Name        string              `json:"name"`
	VariantID   string              `json:"variant_id,omitempty"`
	VariantName string              `json:"variant_name,omitempty"`
	Vars        map[string]any      `json:"vars,omitempty"`
	ExtraArgs   map[string][]string `json:"extra_args,omitempty"`
}

// CompareEffectiveBaseline records which variant, arm, or group value a cohort's deltas use.
type CompareEffectiveBaseline struct {
	Source      string         `json:"source,omitempty"`
	Candidate   string         `json:"candidate,omitempty"`
	VariantName string         `json:"variant_name,omitempty"`
	ArmName     string         `json:"arm_name,omitempty"`
	Value       map[string]any `json:"value,omitempty"`
}

// CompareCohort is one partition of a comparison whose rows share a baseline and residual cells.
type CompareCohort struct {
	CohortID          string                    `json:"cohort_id"`
	PlanID            string                    `json:"plan_id,omitempty"`
	PlanName          string                    `json:"plan_name,omitempty"`
	Kind              CompareCohortKind         `json:"kind"`
	GroupBy           []string                  `json:"group_by,omitempty"`
	ResidualAxes      []string                  `json:"residual_axes,omitempty"`
	EffectiveBaseline *CompareEffectiveBaseline `json:"effective_baseline,omitempty"`
	Arms              []CompareCohortArm        `json:"arms,omitempty"`
}
