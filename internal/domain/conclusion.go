package domain

import "time"

const MaxConclusionEvidence = 8
const MaxFrozenEvidenceBytes = 8 << 20

const EventTypeConclusionRecorded = "conclusion_recorded"

// ConclusionRecord is an immutable ledger event payload recording one research judgment.
type ConclusionRecord struct {
	MoreEvidence []CompareEvidence `json:"more_evidence,omitempty"`
	// EvidenceRequestDigest distinguishes ordered multi-evidence retries even when
	// implicit query defaults differ from the frozen query.
	EvidenceRequestDigest    string                   `json:"evidence_request_digest,omitempty"`
	ID                       string                   `json:"id,omitempty"`
	EventSeq                 int64                    `json:"event_seq,omitempty"`
	ClientRequestID          string                   `json:"client_request_id,omitempty"`
	ExperimentID             string                   `json:"experiment_id"`
	ExperimentName           string                   `json:"experiment_name"`
	VariantID                string                   `json:"variant_id,omitempty"`
	VariantName              string                   `json:"variant_name,omitempty"`
	Note                     string                   `json:"note,omitempty"`
	Conclusion               string                   `json:"conclusion,omitempty"`
	Decision                 string                   `json:"decision,omitempty"`
	Rationale                string                   `json:"rationale,omitempty"`
	Limitations              []string                 `json:"limitations,omitempty"`
	NextQuestions            []string                 `json:"next_questions,omitempty"`
	EvidenceStatus           EvidenceStatus           `json:"evidence_status"`
	EvidenceID               string                   `json:"evidence_id,omitempty"`
	Evidence                 *CompareEvidence         `json:"evidence,omitempty"`
	Interpretation           *CompareInterpretation   `json:"interpretation,omitempty"`
	PlanID                   string                   `json:"plan_id,omitempty"`
	SupersedesJudgmentID     string                   `json:"supersedes_judgment_id,omitempty"`
	Transition               JudgmentTransition       `json:"transition,omitempty"`
	TransitionReason         string                   `json:"transition_reason,omitempty"`
	DesignVerificationStatus DesignVerificationStatus `json:"design_verification_status,omitempty"`
	RecordedAt               time.Time                `json:"recorded_at,omitzero"`
	// PinnedArtifacts are the artifacts that this judgment pinned.
	PinnedArtifacts []PinnedArtifact `json:"pinned_artifacts,omitempty"`
}

// PinnedArtifact is an artifact that a judgment pinned, with its content hash.
type PinnedArtifact struct {
	ArtifactRef
	SHA256 string `json:"sha256"`
}

// Snapshots returns the frozen primary and secondary comparisons in request order.
func (r ConclusionRecord) Snapshots() []*CompareEvidence {
	var all []*CompareEvidence
	if r.Evidence != nil {
		all = append(all, r.Evidence)
	}
	for i := range r.MoreEvidence {
		all = append(all, &r.MoreEvidence[i])
	}
	return all
}
