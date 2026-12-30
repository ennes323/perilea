package domain

import "time"

// JudgmentTransition records how a judgment relates to an earlier recorded judgment.
type JudgmentTransition string

const (
	JudgmentTransitionInitial    JudgmentTransition = "initial"
	JudgmentTransitionMaintained JudgmentTransition = "maintained"
	JudgmentTransitionRevised    JudgmentTransition = "revised"
	JudgmentTransitionSuperseded JudgmentTransition = "superseded"
)

func (t JudgmentTransition) Valid() bool {
	return t == JudgmentTransitionInitial || t == JudgmentTransitionMaintained ||
		t == JudgmentTransitionRevised || t == JudgmentTransitionSuperseded
}

// BriefLinkedPlan summarizes one plan connected to the experiment's research history.
type BriefLinkedPlan struct {
	PlanID                   string                      `json:"plan_id"`
	Name                     string                      `json:"name,omitempty"`
	Status                   PlanStatus                  `json:"status"`
	CreatedAt                time.Time                   `json:"created_at,omitzero"`
	FollowsJudgmentID        string                      `json:"follows_judgment_id,omitempty"`
	Hypothesis               string                      `json:"hypothesis,omitempty"`
	AlternativeHypotheses    []PlanAlternativeHypothesis `json:"alternative_hypotheses,omitempty"`
	AddressesQuestions       []string                    `json:"addresses_questions,omitempty"`
	Baseline                 string                      `json:"baseline,omitempty"`
	PrimaryMetric            string                      `json:"primary_metric,omitempty"`
	SideEffectMetrics        []string                    `json:"side_effect_metrics,omitempty"`
	DesignVerificationStatus DesignVerificationStatus    `json:"design_verification_status,omitempty"`
	DesignVerificationReason string                      `json:"design_verification_reason,omitempty"`
	AcceptanceSummary        string                      `json:"acceptance_summary,omitempty"`
}

// BriefLineageEntry connects one judgment with its predecessor and any follow-up plans.
type BriefLineageEntry struct {
	JudgmentID           string             `json:"judgment_id"`
	EventSeq             int64              `json:"event_seq,omitempty"`
	RecordedAt           time.Time          `json:"recorded_at,omitzero"`
	VariantName          string             `json:"variant_name,omitempty"`
	PlanID               string             `json:"plan_id,omitempty"`
	Decision             string             `json:"decision,omitempty"`
	Transition           JudgmentTransition `json:"transition,omitempty"`
	SupersedesJudgmentID string             `json:"supersedes_judgment_id,omitempty"`
	TransitionReason     string             `json:"transition_reason,omitempty"`
	EvidenceID           string             `json:"evidence_id,omitempty"`
	EvidenceStatus       EvidenceStatus     `json:"evidence_status"`
	FollowUpPlanIDs      []string           `json:"follow_up_plan_ids,omitempty"`
}

// BriefOpenQuestion tracks an open research question carried across judgments and plans.
type BriefOpenQuestion struct {
	Question         string   `json:"question"`
	SourceJudgmentID string   `json:"source_judgment_id,omitempty"`
	AddressedByPlans []string `json:"addressed_by_plans,omitempty"`
	Resolved         bool     `json:"resolved,omitempty"`
}
