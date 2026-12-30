package domain

type MetricComparator string

const (
	MetricComparatorGT  MetricComparator = "gt"
	MetricComparatorGTE MetricComparator = "gte"
	MetricComparatorLT  MetricComparator = "lt"
	MetricComparatorLTE MetricComparator = "lte"
	MetricComparatorEQ  MetricComparator = "eq"
)

func (c MetricComparator) Valid() bool {
	return c == MetricComparatorGT || c == MetricComparatorGTE ||
		c == MetricComparatorLT || c == MetricComparatorLTE || c == MetricComparatorEQ
}

type MetricDirection string

const (
	MetricDirectionHigherIsBetter MetricDirection = "higher_is_better"
	MetricDirectionLowerIsBetter  MetricDirection = "lower_is_better"
)

// Direction returns the polarity implied by an ordered threshold.
func (c MetricComparator) Direction() MetricDirection {
	switch c {
	case MetricComparatorGT, MetricComparatorGTE:
		return MetricDirectionHigherIsBetter
	case MetricComparatorLT, MetricComparatorLTE:
		return MetricDirectionLowerIsBetter
	}
	return ""
}

// PlanAcceptanceCriterion states a threshold condition for one metric (raw mean or baseline delta).
type PlanAcceptanceCriterion struct {
	Metric          string           `json:"metric"`
	StepName        string           `json:"step_name,omitempty"`
	Comparator      MetricComparator `json:"comparator"`
	Threshold       float64          `json:"threshold"`
	AgainstBaseline bool             `json:"against_baseline,omitempty"`
	Condition       map[string]any   `json:"condition,omitempty"`
}

// PlanResearchSpec declares optional research design intent for a plan.
// It is never included in run fingerprints or idempotency keys.
type PlanResearchSpec struct {
	Hypothesis            string                      `json:"hypothesis,omitempty"`
	Baseline              string                      `json:"baseline,omitempty"`
	ChangedVars           map[string]any              `json:"changed_vars,omitempty"`
	ChangedVarsByArm      map[string]map[string]any   `json:"changed_vars_by_arm,omitempty"`
	ControlledVars        map[string]any              `json:"controlled_vars,omitempty"`
	PrimaryMetric         string                      `json:"primary_metric,omitempty"`
	RequiredMetrics       []string                    `json:"required_metrics,omitempty"`
	SideEffectMetrics     []string                    `json:"side_effect_metrics,omitempty"`
	MetricDirections      map[string]MetricDirection  `json:"metric_directions,omitempty"`
	PrimaryStep           string                      `json:"primary_step,omitempty"`
	AcceptanceCriteria    []PlanAcceptanceCriterion   `json:"acceptance_criteria,omitempty"`
	FollowsJudgmentID     string                      `json:"follows_judgment_id,omitempty"`
	AddressesQuestions    []string                    `json:"addresses_questions,omitempty"`
	AlternativeHypotheses []PlanAlternativeHypothesis `json:"alternative_hypotheses,omitempty"`
	ResourceBudget        *PlanResourceBudget         `json:"resource_budget,omitempty"`
}

// PlanAlternativeHypothesis declares one competing explanation that a follow-up plan distinguishes.
type PlanAlternativeHypothesis struct {
	Name                string `json:"name"`
	Description         string `json:"description,omitempty"`
	Prediction          string `json:"prediction,omitempty"`
	DistinguishingCheck string `json:"distinguishing_check,omitempty"`
}

// PlanResourceBudget declares optional non-blocking resource bounds for a plan.
type PlanResourceBudget struct {
	MaxRuns    int    `json:"max_runs,omitempty"`
	MaxGPURuns int    `json:"max_gpu_runs,omitempty"`
	Note       string `json:"note,omitempty"`
}
