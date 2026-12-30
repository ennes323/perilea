package domain

type DesignVerificationStatus string

const (
	DesignVerificationPending    DesignVerificationStatus = "pending"
	DesignVerificationPass       DesignVerificationStatus = "pass"
	DesignVerificationMismatch   DesignVerificationStatus = "mismatch"
	DesignVerificationUnverified DesignVerificationStatus = "unverified"
)

func (s DesignVerificationStatus) Valid() bool {
	return s == DesignVerificationPending || s == DesignVerificationPass ||
		s == DesignVerificationMismatch || s == DesignVerificationUnverified
}

// DesignFindingKind distinguishes the category of a pre-submit or observed design check finding.
type DesignFindingKind string

const (
	DesignFindingNoSucceededRuns          DesignFindingKind = "no_succeeded_runs"
	DesignFindingIncompleteCells          DesignFindingKind = "incomplete_cells"
	DesignFindingIntendedChangeMissing    DesignFindingKind = "intended_change_missing"
	DesignFindingIntendedChangeUnwired    DesignFindingKind = "intended_change_unwired"
	DesignFindingControlledVarChanged     DesignFindingKind = "controlled_var_changed"
	DesignFindingControlledVarVaried      DesignFindingKind = "controlled_var_varied"
	DesignFindingRequiredMetricMissing    DesignFindingKind = "required_metric_missing"
	DesignFindingConfigUnreported         DesignFindingKind = "config_unreported"
	DesignFindingConfigKeyUnreported      DesignFindingKind = "config_key_unreported"
	DesignFindingBaselineMissing          DesignFindingKind = "baseline_missing"
	DesignFindingBaselineDrifted          DesignFindingKind = "baseline_drifted"
	DesignFindingVarConflict              DesignFindingKind = "var_conflict"
	DesignFindingUnknownPrimaryStep       DesignFindingKind = "unknown_primary_step"
	DesignFindingOperatingPointMismatch   DesignFindingKind = "operating_point_mismatch"
	DesignFindingOperatingPointUnverified DesignFindingKind = "operating_point_unverified"
	DesignFindingResourceBudgetExceeded   DesignFindingKind = "resource_budget_exceeded"

	// DesignFindingUnknownChangedVarsCandidate marks a changed_vars_by_arm entry for no declared arm or variant.
	DesignFindingUnknownChangedVarsCandidate DesignFindingKind = "changed_vars_unknown_candidate"
	// DesignFindingAcceptanceNoCandidates marks baseline acceptance criteria with no candidate besides the baseline.
	DesignFindingAcceptanceNoCandidates DesignFindingKind = "acceptance_no_candidates"
)

type DesignFinding struct {
	Kind        DesignFindingKind `json:"kind"`
	Phase       string            `json:"phase"` // "pre_submit" | "observed"
	RunID       string            `json:"run_id,omitempty"`
	VariantName string            `json:"variant_name,omitempty"`
	ArmName     string            `json:"arm_name,omitempty"`
	GroupValues map[string]any    `json:"group_values,omitempty"`
	StepName    string            `json:"step_name,omitempty"`
	Key         string            `json:"key,omitempty"`
	Expected    string            `json:"expected,omitempty"`
	Observed    string            `json:"observed,omitempty"`
	Message     string            `json:"message"`
}

type RunDesignObservation struct {
	RunID                  string         `json:"run_id"`
	VariantName            string         `json:"variant_name,omitempty"`
	ArmName                string         `json:"arm_name,omitempty"`
	GroupValues            map[string]any `json:"group_values,omitempty"`
	Revision               int            `json:"revision,omitempty"`
	StepName               string         `json:"step_name"`
	Status                 RunStatus      `json:"status"`
	ConfigReportStatus     string         `json:"config_report_status"` // "reported" | "unverified"
	ObservedConfig         map[string]any `json:"observed_config,omitempty"`
	MeasuredMetrics        []string       `json:"measured_metrics,omitempty"`
	MissingRequiredMetrics []string       `json:"missing_required_metrics,omitempty"`
}

type AcceptanceResult struct {
	Criterion          PlanAcceptanceCriterion `json:"criterion"`
	VariantName        string                  `json:"variant_name,omitempty"`
	ArmName            string                  `json:"arm_name,omitempty"`
	GroupValues        map[string]any          `json:"group_values,omitempty"`
	Status             string                  `json:"status"`                     // "passed" | "failed" | "unverified" | "condition_mismatch"
	ConditionStatus    string                  `json:"condition_status,omitempty"` // "matched" | "mismatch" | "unverified"
	ObservedConditions []string                `json:"observed_conditions,omitempty"`
	ObservedValue      *float64                `json:"observed_value,omitempty"`
	BaselineValue      *float64                `json:"baseline_value,omitempty"`
	Message            string                  `json:"message"`
}

type PlanDesignVerification struct {
	Status                DesignVerificationStatus `json:"status"`
	Phase                 string                   `json:"phase"` // "pre_submit" | "observed"
	Hypothesis            string                   `json:"hypothesis,omitempty"`
	Baseline              string                   `json:"baseline,omitempty"`
	FollowsJudgmentID     string                   `json:"follows_judgment_id,omitempty"`
	PrimaryMetric         string                   `json:"primary_metric,omitempty"`
	RequiredMetrics       []string                 `json:"required_metrics,omitempty"`
	SideEffectMetrics     []string                 `json:"side_effect_metrics,omitempty"`
	CheckedRuns           int                      `json:"checked_runs"`
	ConfigReported        int                      `json:"config_reported"`
	ConfigUnverified      int                      `json:"config_unverified"`
	CellsTotal            int                      `json:"cells_total,omitempty"`
	CellsConfigReported   int                      `json:"cells_config_reported,omitempty"`
	CellsConfigUnverified int                      `json:"cells_config_unverified,omitempty"`
	Findings              []DesignFinding          `json:"findings,omitempty"`
	Observations          []RunDesignObservation   `json:"observations,omitempty"`
	AcceptanceResults     []AcceptanceResult       `json:"acceptance_results,omitempty"`
}
