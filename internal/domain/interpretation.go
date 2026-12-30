package domain

// CompareLimitationKind categorizes structural caveats of a comparison report.
type CompareLimitationKind string

const (
	LimitationIgnoredArgsDiffer        CompareLimitationKind = "ignored_args_differ"
	LimitationRepeatedCellObservations CompareLimitationKind = "repeated_cell_observations"
	LimitationUnpairedCells            CompareLimitationKind = "unpaired_cells"
	LimitationSingleCellDriven         CompareLimitationKind = "single_cell_driven"
	LimitationNullOrUndefinedMetric    CompareLimitationKind = "null_or_undefined_metric"
	LimitationOperatingPointMismatch   CompareLimitationKind = "operating_point_mismatch"
	LimitationOperatingPointUnverified CompareLimitationKind = "operating_point_unverified"
	LimitationSmallSampleSize          CompareLimitationKind = "small_sample_size"
	LimitationSideEffectRegression     CompareLimitationKind = "side_effect_regression"
	LimitationBaselineUnobserved       CompareLimitationKind = "baseline_unobserved"
)

// CompareCellSummary collapses repeated succeeded runs that share one matrix cell_key.
type CompareCellSummary struct {
	CellKey          string         `json:"cell_key"`
	MatrixVars       map[string]any `json:"matrix_vars,omitempty"`
	ObservationCount int            `json:"observation_count"`
	Repeated         bool           `json:"repeated,omitempty"`
	Mean             float64        `json:"mean"`
	Min              float64        `json:"min"`
	Max              float64        `json:"max"`
	RunIDs           []string       `json:"run_ids"`
}

// CompareMetricCellBreakdown separates distinct matrix cells from total run observations for one metric.
type CompareMetricCellBreakdown struct {
	VariantName      string               `json:"variant_name"`
	CohortID         string               `json:"cohort_id,omitempty"`
	ArmName          string               `json:"arm_name,omitempty"`
	GroupValues      map[string]any       `json:"group_values,omitempty"`
	Revision         int                  `json:"revision"`
	StepName         string               `json:"step_name,omitempty"`
	Metric           string               `json:"metric"`
	UniqueCellCount  int                  `json:"unique_cell_count"`
	ObservationCount int                  `json:"observation_count"`
	CellMean         float64              `json:"cell_mean"`
	CellStd          float64              `json:"cell_std"`
	ZeroCellCount    int                  `json:"zero_cell_count,omitempty"`
	Cells            []CompareCellSummary `json:"cells,omitempty"`
}

// CompareMissingMetric distinguishes explicit null/non-numeric or absent values from finite 0.
type CompareMissingMetric struct {
	VariantName   string         `json:"variant_name"`
	CohortID      string         `json:"cohort_id,omitempty"`
	ArmName       string         `json:"arm_name,omitempty"`
	GroupValues   map[string]any `json:"group_values,omitempty"`
	Revision      int            `json:"revision"`
	StepName      string         `json:"step_name,omitempty"`
	Metric        string         `json:"metric"`
	Status        string         `json:"status"` // "all_missing" | "all_null" | "partial_null" | "partial_missing"
	FiniteCount   int            `json:"finite_count"`
	ZeroCount     int            `json:"zero_count"`
	NullCount     int            `json:"null_count"`
	MissingCount  int            `json:"missing_count"`
	NullRunIDs    []string       `json:"null_run_ids,omitempty"`
	MissingRunIDs []string       `json:"missing_run_ids,omitempty"`
	Message       string         `json:"message"`
}

// PairedCellDelta is candidate minus baseline on one shared matrix cell.
type PairedCellDelta struct {
	CellKey               string         `json:"cell_key"`
	MatrixVars            map[string]any `json:"matrix_vars,omitempty"`
	CandidateValue        float64        `json:"candidate_value"`
	BaselineValue         float64        `json:"baseline_value"`
	Delta                 float64        `json:"delta"`
	CandidateObservations int            `json:"candidate_observations"`
	BaselineObservations  int            `json:"baseline_observations"`
	CandidateRunIDs       []string       `json:"candidate_run_ids"`
	BaselineRunIDs        []string       `json:"baseline_run_ids"`
	Repeated              bool           `json:"repeated,omitempty"`
}

// LeaveOneCellOutDelta reports how the paired mean delta changes when one cell is omitted.
type LeaveOneCellOutDelta struct {
	OmittedCellKey     string         `json:"omitted_cell_key"`
	OmittedMatrixVars  map[string]any `json:"omitted_matrix_vars,omitempty"`
	RemainingCellCount int            `json:"remaining_cell_count"`
	PairedMeanDelta    float64        `json:"paired_mean_delta"`
	DeltaShift         float64        `json:"delta_shift"`
	SignFlipped        bool           `json:"sign_flipped,omitempty"`
	EffectVanished     bool           `json:"effect_vanished,omitempty"`
}

// PairedMetricComparison summarizes matched-cell differences and leave-one-out sensitivity.
type PairedMetricComparison struct {
	VariantName            string                 `json:"variant_name"`
	Revision               int                    `json:"revision"`
	BaselineVariant        string                 `json:"baseline_variant"`
	BaselineRevision       int                    `json:"baseline_revision"`
	CohortID               string                 `json:"cohort_id,omitempty"`
	ArmName                string                 `json:"arm_name,omitempty"`
	GroupValues            map[string]any         `json:"group_values,omitempty"`
	BaselineArm            string                 `json:"baseline_arm,omitempty"`
	BaselineGroupValues    map[string]any         `json:"baseline_group_values,omitempty"`
	CodeChanged            *bool                  `json:"code_changed,omitempty"`
	ChangedVars            []string               `json:"changed_vars,omitempty"`
	StepName               string                 `json:"step_name,omitempty"`
	Metric                 string                 `json:"metric"`
	PairedCellCount        int                    `json:"paired_cell_count"`
	UnpairedCandidateCells []string               `json:"unpaired_candidate_cells,omitempty"`
	UnpairedBaselineCells  []string               `json:"unpaired_baseline_cells,omitempty"`
	PairedMeanDelta        float64                `json:"paired_mean_delta"`
	PairedStdDelta         float64                `json:"paired_std_delta"`
	MinDelta               float64                `json:"min_delta"`
	MaxDelta               float64                `json:"max_delta"`
	PositiveCount          int                    `json:"positive_count"`
	NegativeCount          int                    `json:"negative_count"`
	ZeroCount              int                    `json:"zero_count"`
	SingleCellDriven       bool                   `json:"single_cell_driven,omitempty"`
	DriverCells            []string               `json:"driver_cells,omitempty"`
	Cells                  []PairedCellDelta      `json:"cells,omitempty"`
	LeaveOneOut            []LeaveOneCellOutDelta `json:"leave_one_out,omitempty"`
}

// SideEffectAssessment highlights a non-primary/side-effect metric and its measurement condition status.
type SideEffectAssessment struct {
	VariantName        string         `json:"variant_name"`
	CohortID           string         `json:"cohort_id,omitempty"`
	ArmName            string         `json:"arm_name,omitempty"`
	GroupValues        map[string]any `json:"group_values,omitempty"`
	Revision           int            `json:"revision"`
	StepName           string         `json:"step_name,omitempty"`
	Metric             string         `json:"metric"`
	DeclaredSideEffect bool           `json:"declared_side_effect,omitempty"`
	PairedCellCount    int            `json:"paired_cell_count,omitempty"`
	PairedMeanDelta    *float64       `json:"paired_mean_delta,omitempty"`
	RequiredCondition  map[string]any `json:"required_condition,omitempty"`
	ObservedConditions []string       `json:"observed_conditions,omitempty"`
	ConditionStatus    string         `json:"condition_status,omitempty"` // "matched" | "mismatch" | "unverified"
	Status             string         `json:"status"`                     // "ok" | "regressed" | "threshold_failed" | "condition_mismatch" | "unverified" | "undefined"
	Message            string         `json:"message"`
}

// CompareLimitation describes one concrete caveat an agent must weigh before concluding.
type CompareLimitation struct {
	Kind        CompareLimitationKind `json:"kind"`
	VariantName string                `json:"variant_name,omitempty"`
	CohortID    string                `json:"cohort_id,omitempty"`
	ArmName     string                `json:"arm_name,omitempty"`
	GroupValues map[string]any        `json:"group_values,omitempty"`
	StepName    string                `json:"step_name,omitempty"`
	Metric      string                `json:"metric,omitempty"`
	CellKeys    []string              `json:"cell_keys,omitempty"`
	RunIDs      []string              `json:"run_ids,omitempty"`
	Message     string                `json:"message"`
}

// CompareInterpretation holds cell-aware, paired, sensitivity, side-effect, and limitation analyses.
type CompareInterpretation struct {
	BaselineVariant     string                       `json:"baseline_variant,omitempty"`
	BaselineSource      string                       `json:"baseline_source,omitempty"` // "query" | "plan_research"
	BaselineArm         string                       `json:"baseline_arm,omitempty"`
	BaselineGroupValues map[string]any               `json:"baseline_group_values,omitempty"`
	ResidualAxes        []string                     `json:"residual_axes,omitempty"`
	PrimaryMetric       string                       `json:"primary_metric,omitempty"`
	CellBreakdowns      []CompareMetricCellBreakdown `json:"cell_breakdowns,omitempty"`
	MissingMetrics      []CompareMissingMetric       `json:"missing_metrics,omitempty"`
	Paired              []PairedMetricComparison     `json:"paired,omitempty"`
	SideEffects         []SideEffectAssessment       `json:"side_effects,omitempty"`
	Limitations         []CompareLimitation          `json:"limitations,omitempty"`
}
