package domain

// BriefCodeDrift compares a variant's code at judgment time against its current latest revision.
type BriefCodeDrift struct {
	VariantID       string `json:"variant_id"`
	VariantName     string `json:"variant_name"`
	JudgedRevision  int    `json:"judged_revision"`
	JudgedCommit    string `json:"judged_commit,omitempty"`
	JudgedTreeHash  string `json:"judged_tree_hash,omitempty"`
	CurrentRevision int    `json:"current_revision"`
	CurrentCommit   string `json:"current_commit,omitempty"`
	CurrentTreeHash string `json:"current_tree_hash,omitempty"`
	Changed         bool   `json:"changed"`
	DiffStat        string `json:"diff_stat,omitempty"`
}

// BriefRunAvailability separates stored ledger metrics from retrievable files on Hub/Workers.
type BriefRunAvailability struct {
	RunID                  string    `json:"run_id"`
	VariantName            string    `json:"variant_name,omitempty"`
	Revision               int       `json:"revision,omitempty"`
	StepName               string    `json:"step_name,omitempty"`
	Status                 RunStatus `json:"status"`
	SupersededBy           string    `json:"superseded_by,omitempty"`
	StoredMetricsAvailable bool      `json:"stored_metrics_available"`
	HubRunDirPresent       bool      `json:"hub_run_dir_present"`
	CollectedFiles         []string  `json:"collected_files,omitempty"`
	RetrievableArtifacts   []string  `json:"retrievable_artifacts,omitempty"`
	MissingArtifacts       []string  `json:"missing_artifacts,omitempty"`
}

// BriefJudgment pairs one recorded or legacy judgment with live code drift and file availability.
type BriefJudgment struct {
	Record          ConclusionRecord       `json:"record"`
	Legacy          bool                   `json:"legacy,omitempty"`
	CodeDrift       []BriefCodeDrift       `json:"code_drift,omitempty"`
	RunAvailability []BriefRunAvailability `json:"run_availability,omitempty"`
}

// BriefVariantSummary summarizes one variant's current snapshot and latest recorded judgment.
type BriefVariantSummary struct {
	VariantID        string         `json:"variant_id"`
	VariantName      string         `json:"variant_name"`
	Revision         int            `json:"revision"`
	SnapshotCommit   string         `json:"snapshot_commit"`
	CodeTreeHash     string         `json:"code_tree_hash"`
	Note             string         `json:"note,omitempty"`
	Conclusion       string         `json:"conclusion,omitempty"`
	EvidenceStatus   EvidenceStatus `json:"evidence_status,omitempty"`
	LatestJudgmentID string         `json:"latest_judgment_id,omitempty"`
	LatestJudgment   *BriefJudgment `json:"latest_judgment,omitempty"`
}

// BriefReport is the handover summary returned by CLI `perilea brief` and MCP `brief`.
type BriefReport struct {
	Experiment       Experiment            `json:"experiment"`
	Variant          *Variant              `json:"variant,omitempty"`
	LatestJudgment   *BriefJudgment        `json:"latest_judgment,omitempty"`
	LatestJudgmentID string                `json:"latest_judgment_id,omitempty"`
	VariantJudgments []BriefJudgment       `json:"variant_judgments,omitempty"`
	History          []BriefJudgment       `json:"history,omitempty"`
	Variants         []BriefVariantSummary `json:"variants,omitempty"`
	Lineage          []BriefLineageEntry   `json:"lineage,omitempty"`
	LinkedPlans      []BriefLinkedPlan     `json:"linked_plans,omitempty"`
	OpenQuestions    []BriefOpenQuestion   `json:"open_questions,omitempty"`
	CurrentNames     *CurrentNames         `json:"current_names,omitempty"`
}
