package transport

import (
	"context"
	"fmt"
	"io"
	"slices"
	"strings"
	"time"

	"github.com/ennes323/perilea/internal/domain"
)

// CapabilityWorktreeRepoPath is advertised by Hubs that accept repo_path on
// snapshot and run submission and report source_* provenance.
const CapabilityWorktreeRepoPath = "worktree_repo_path"

// CapabilityLedgerLifecycle is advertised by Hubs that rename, archive, unarchive, and delete
// experiments and variants and accept include_archived in comparisons.
const CapabilityLedgerLifecycle = "ledger_lifecycle"

// CapabilityArtifactProtection is advertised by Hubs that pin artifacts with a
// judgment (pin_artifacts) and copy remote artifacts to the Hub (artifact pull).
const CapabilityArtifactProtection = "artifact_protection"

const (
	CapabilityScratchDAGPlans       = "scratch_dag_plans"
	CapabilityMultiEvidenceConclude = "multi_evidence_conclude"
	CapabilityPlanPriority          = "plan_priority"
	CapabilityExternalInputs        = "hub_external_inputs"
	CapabilityArmStepResources      = "arm_step_resources"
	CapabilityMetricDirections      = "metric_directions"
	CapabilityLostForceRelease      = "lost_force_release"
	CapabilityRunOutputsGC          = "run_outputs_gc"
)

type HubHealthResponse struct {
	Status       string    `json:"status"`
	Version      string    `json:"version"`
	HubHome      string    `json:"hub_home"`
	StartedAt    time.Time `json:"started_at"`
	Capabilities []string  `json:"capabilities,omitempty"`
}

// HasCapability reports whether the Hub advertised cap. A Hub that omits
// capabilities supports none.
func (h HubHealthResponse) HasCapability(cap string) bool {
	return slices.Contains(h.Capabilities, cap)
}

type RegisterNodeRequest struct {
	Name      string          `json:"name"`
	Mode      domain.NodeMode `json:"mode"`
	SSHTarget string          `json:"ssh_target"`
	WorkRoot  string          `json:"work_root"`
}

type UpsertExperimentRequest struct {
	Experiment domain.Experiment `json:"experiment"`
}

type SnapshotVariantRequest struct {
	AllowUnsuccessful      bool   `json:"allow_unsuccessful,omitempty"`
	ExperimentName         string `json:"experiment_name"`
	VariantName            string `json:"variant_name"`
	ParentVariantName      string `json:"parent_variant_name"`
	Note                   string `json:"note"`
	CleanOnly              bool   `json:"clean_only"`
	MaxUntrackedFileBytes  int64  `json:"max_untracked_file_bytes"`
	MaxUntrackedTotalBytes int64  `json:"max_untracked_total_bytes"`
	FromRunID              string `json:"from_run_id,omitempty"`
	SourceRef              string `json:"source_ref,omitempty"`
	RepoPath               string `json:"repo_path,omitempty"`
}

type SnapshotVariantResponse struct {
	Variant        domain.Variant         `json:"variant"`
	Revision       domain.VariantRevision `json:"revision"`
	Snapshot       domain.SnapshotResult  `json:"snapshot"`
	SourceWorktree string                 `json:"source_worktree,omitempty"`
	SourceCommit   string                 `json:"source_commit,omitempty"`
	Dirty          *bool                  `json:"dirty,omitempty"`
}

type Workspace struct {
	ExperimentName string `json:"experiment_name"`
	VariantName    string `json:"variant_name"`
	Path           string `json:"path"`
	HeadCommit     string `json:"head_commit"`
	Locked         bool   `json:"locked"`
	LockReason     string `json:"lock_reason,omitempty"`
	Dirty          bool   `json:"dirty"`
	Missing        bool   `json:"missing,omitempty"`
}

type OpenWorkspaceRequest struct {
	ExperimentName string `json:"experiment_name"`
	VariantName    string `json:"variant_name"`
	Dir            string `json:"dir,omitempty"`
	SourceRef      string `json:"source_ref,omitempty"`
	Revision       int    `json:"revision,omitempty"`
}

type OpenWorkspaceResponse struct {
	Workspace Workspace `json:"workspace"`
}

type ListWorkspacesResponse struct {
	ExperimentName string      `json:"experiment_name"`
	Workspaces     []Workspace `json:"workspaces"`
}

type CloseWorkspaceRequest struct {
	ExperimentName string `json:"experiment_name"`
	VariantName    string `json:"variant_name"`
	DiscardDirty   bool   `json:"discard_dirty,omitempty"`
	DiscardIgnored bool   `json:"discard_ignored,omitempty"`
}

type CloseWorkspaceResponse struct {
	Workspace Workspace `json:"workspace"`
	Closed    bool      `json:"closed"`
}

type SubmitRunRequest struct {
	ExperimentName      string                  `json:"experiment_name"`
	VariantName         string                  `json:"variant_name"`
	BaseVariantName     string                  `json:"base_variant_name,omitempty"`
	StepName            string                  `json:"step_name"`
	Kind                string                  `json:"kind"`
	NodeName            string                  `json:"node_name"`
	Scope               domain.RunScope         `json:"scope"`
	Priority            int                     `json:"priority"`
	Command             []string                `json:"command"`
	MatrixVars          map[string]any          `json:"matrix_vars"`
	Env                 map[string]string       `json:"env"`
	VenvPath            string                  `json:"venv_path"`
	GPUIDs              []string                `json:"gpu_ids"`
	GPUs                int                     `json:"gpus,omitempty"`
	GPUMemoryMiB        int64                   `json:"gpu_memory_mib,omitempty"`
	GPUPacking          domain.GPUPackingPolicy `json:"gpu_packing,omitempty"`
	Artifacts           []ArtifactSpec          `json:"artifacts"`
	ResultFiles         []string                `json:"result_files"`
	StallTimeoutSeconds int64                   `json:"stall_timeout_seconds"`
	RepoPath            string                  `json:"repo_path,omitempty"`
}

type SubmitPlanRequest struct {
	ClientRequestID string          `json:"client_request_id"`
	Spec            domain.PlanSpec `json:"spec"`
	DryRun          bool            `json:"dry_run"`
	Scratch         bool            `json:"scratch,omitempty"`
}

type SubmitPlanResponse struct {
	Plan                   domain.Plan                    `json:"plan"`
	Slots                  []domain.PlanSlot              `json:"slots"`
	Runs                   []domain.Run                   `json:"runs"`
	ReusedCount            int                            `json:"reused_count"`
	CreatedCount           int                            `json:"created_count"`
	PendingDownstreamCount int                            `json:"pending_downstream_count"`
	Existed                bool                           `json:"existed"`
	DryRun                 bool                           `json:"dry_run"`
	Warnings               []string                       `json:"warnings,omitempty"`
	DesignVerification     *domain.PlanDesignVerification `json:"design_verification,omitempty"`
	CurrentNames           *domain.CurrentNames           `json:"current_names,omitempty"`
}

type PlanDetailResponse struct {
	Plan               domain.Plan                    `json:"plan"`
	Slots              []domain.PlanSlot              `json:"slots"`
	Deps               []domain.PlanSlotDep           `json:"deps"`
	Runs               []domain.Run                   `json:"runs"`
	DesignVerification *domain.PlanDesignVerification `json:"design_verification,omitempty"`
	CurrentNames       *domain.CurrentNames           `json:"current_names,omitempty"`
}

type ControlAction string

const (
	ControlActionPause    ControlAction = "pause"
	ControlActionResume   ControlAction = "resume"
	ControlActionCancel   ControlAction = "cancel"
	ControlActionRetry    ControlAction = "retry"
	ControlActionMarkLost ControlAction = "mark_lost"
)

type ControlPlanRequest struct {
	ForceRelease   bool          `json:"force_release,omitempty"`
	Action         ControlAction `json:"action"`
	PlanID         string        `json:"plan_id"`
	RunID          string        `json:"run_id"`
	SlotID         string        `json:"slot_id"`
	Reason         string        `json:"reason"`
	TimeoutSeconds int           `json:"timeout_seconds"`
}

type ControlPlanResponse struct {
	Plan            *domain.Plan `json:"plan"`
	Run             *domain.Run  `json:"run"`
	ReopenedSlotIDs []string     `json:"reopened_slot_ids"`
	CancelledRunIDs []string     `json:"cancelled_run_ids"`
}

type WaitEventRequest struct {
	AfterSeq       int64  `json:"after_seq"`
	PlanID         string `json:"plan_id"`
	RunID          string `json:"run_id"`
	ExperimentID   string `json:"experiment_id"`
	TimeoutSeconds int    `json:"timeout_seconds"`
	Payload        string `json:"payload,omitempty"`
	Limit          int    `json:"limit,omitempty"`
}

type WaitEventResponse struct {
	HasMore  bool           `json:"has_more,omitempty"`
	Events   []domain.Event `json:"events"`
	LastSeq  int64          `json:"last_seq"`
	Terminal bool           `json:"terminal"`
}

type EvidenceRef struct {
	CompareQuery *domain.CompareQuery `json:"compare_query,omitempty"`
	Query        *domain.CompareQuery `json:"query,omitempty"`
	EvidenceID   string               `json:"evidence_id"`
}

// ResolveQuery canonicalizes the optional query alias onto CompareQuery and
// rejects requests that supply differing compare_query and query objects.
func (r *EvidenceRef) ResolveQuery() (*domain.CompareQuery, error) {
	if r.CompareQuery != nil && r.Query != nil && !r.CompareQuery.Equal(*r.Query) {
		return nil, fmt.Errorf("%w: conflicting compare_query and query in more_evidence; use one spelling", domain.ErrInvalidArgument)
	}
	if r.CompareQuery == nil {
		r.CompareQuery = r.Query
	}
	r.Query = nil
	return r.CompareQuery, nil
}

type ConcludeRequest struct {
	MoreEvidence         []EvidenceRef             `json:"more_evidence,omitempty"`
	ExperimentName       string                    `json:"experiment_name"`
	VariantName          string                    `json:"variant_name,omitempty"`
	Note                 *string                   `json:"note,omitempty"`
	Conclusion           *string                   `json:"conclusion,omitempty"`
	Decision             string                    `json:"decision,omitempty"`
	Rationale            string                    `json:"rationale,omitempty"`
	Limitations          []string                  `json:"limitations,omitempty"`
	NextQuestions        []string                  `json:"next_questions,omitempty"`
	EvidenceID           string                    `json:"evidence_id,omitempty"`
	CompareQuery         *domain.CompareQuery      `json:"compare_query,omitempty"`
	PlanID               string                    `json:"plan_id,omitempty"`
	SupersedesJudgmentID string                    `json:"supersedes_judgment_id,omitempty"`
	Transition           domain.JudgmentTransition `json:"transition,omitempty"`
	TransitionReason     string                    `json:"transition_reason,omitempty"`
	ClientRequestID      string                    `json:"client_request_id,omitempty"`
	PinArtifacts         []domain.ArtifactRef      `json:"pin_artifacts,omitempty"`
}

type ConcludeResponse struct {
	Experiment *domain.Experiment       `json:"experiment"`
	Variant    *domain.Variant          `json:"variant"`
	Record     *domain.ConclusionRecord `json:"record,omitempty"`
	Existed    bool                     `json:"existed,omitempty"`
}

type BriefRequest struct {
	ExperimentName string `json:"experiment_name"`
	VariantName    string `json:"variant_name,omitempty"`
	Detail         string `json:"detail,omitempty"`
	JudgmentID     string `json:"judgment_id,omitempty"`
}

type LedgerAction string

const (
	LedgerActionRename    LedgerAction = "rename"
	LedgerActionArchive   LedgerAction = "archive"
	LedgerActionUnarchive LedgerAction = "unarchive"
	LedgerActionDelete    LedgerAction = "delete"
)

// ManageLedgerRequest targets the experiment when VariantName is empty, and the variant otherwise.
type ManageLedgerRequest struct {
	Action         LedgerAction `json:"action"`
	ExperimentName string       `json:"experiment_name"`
	VariantName    string       `json:"variant_name,omitempty"`
	NewName        string       `json:"new_name,omitempty"`
}

// ManageLedgerResponse returns the target after the action, or as it was before a delete.
// Changed is false when the target already had the requested state.
type ManageLedgerResponse struct {
	Action     LedgerAction       `json:"action"`
	Experiment *domain.Experiment `json:"experiment,omitempty"`
	Variant    *domain.Variant    `json:"variant,omitempty"`
	Changed    bool               `json:"changed"`
}

type NodeAction string

const (
	NodeActionList     NodeAction = "list"
	NodeActionRegister NodeAction = "register"
	NodeActionDrain    NodeAction = "drain"
	NodeActionUndrain  NodeAction = "undrain"
	NodeActionRetire   NodeAction = "retire"
	NodeActionTeardown NodeAction = "teardown"
	NodeActionUpgrade  NodeAction = "upgrade"
	NodeActionUpdate   NodeAction = "update"
)

type ManageNodeRequest struct {
	Action         NodeAction                `json:"action"`
	Name           string                    `json:"name,omitempty"`
	Mode           domain.NodeMode           `json:"mode,omitempty"`
	WorkRoot       string                    `json:"work_root,omitempty"`
	SSHTarget      string                    `json:"ssh_target,omitempty"`
	ArtifactPolicy domain.ArtifactPullPolicy `json:"artifact_policy,omitempty"`
	MaxGPURuns     *int                      `json:"max_gpu_runs,omitempty"`
}

type NodePreflight struct {
	WorkerVersion    string   `json:"worker_version,omitempty"`
	WorkerInstanceID string   `json:"worker_instance_id,omitempty"`
	RsyncVersion     string   `json:"rsync_version,omitempty"`
	UVVersion        string   `json:"uv_version,omitempty"`
	Warnings         []string `json:"warnings,omitempty"`
}

type TeardownArtifactResult struct {
	RunID      string `json:"run_id"`
	ArtifactID string `json:"artifact_id"`
	Name       string `json:"name"`
	SHA256     string `json:"sha256"`
	SizeBytes  int64  `json:"size_bytes"`
	HubPath    string `json:"hub_path,omitempty"`
	Reason     string `json:"reason,omitempty"`
}

type NodeTeardownReport struct {
	Policy           domain.ArtifactPullPolicy `json:"policy"`
	PulledArtifacts  []TeardownArtifactResult  `json:"pulled_artifacts,omitempty"`
	SkippedArtifacts []TeardownArtifactResult  `json:"skipped_artifacts,omitempty"`
	FailedArtifacts  []TeardownArtifactResult  `json:"failed_artifacts,omitempty"`
	RemoteCleaned    bool                      `json:"remote_cleaned"`
	Deferred         bool                      `json:"deferred"`
	DeferredStage    string                    `json:"deferred_stage,omitempty"`
	Error            string                    `json:"error,omitempty"`
	Warnings         []string                  `json:"warnings,omitempty"`
}

type NodeUpgradeReport struct {
	PreviousVersion    string   `json:"previous_version,omitempty"`
	NewVersion         string   `json:"new_version,omitempty"`
	PreviousInstanceID string   `json:"previous_instance_id,omitempty"`
	NewInstanceID      string   `json:"new_instance_id,omitempty"`
	Warnings           []string `json:"warnings,omitempty"`
}

type ManageNodeResponse struct {
	Node      *domain.Node        `json:"node"`
	Nodes     []domain.Node       `json:"nodes"`
	Preflight *NodePreflight      `json:"preflight,omitempty"`
	Teardown  *NodeTeardownReport `json:"teardown,omitempty"`
	Upgrade   *NodeUpgradeReport  `json:"upgrade,omitempty"`
}

type SyncNodeRequest struct {
	ExperimentName string   `json:"experiment_name"`
	NodeNames      []string `json:"node_names,omitempty"`
}

type DatasetSyncResult struct {
	Name             string `json:"name"`
	ManifestHash     string `json:"manifest_hash"`
	Status           string `json:"status"`
	FilesTransferred int64  `json:"files_transferred"`
	BytesTransferred int64  `json:"bytes_transferred"`
	LinkDest         string `json:"link_dest,omitempty"`
	Error            string `json:"error,omitempty"`
}

const EnvStatusAwaitingVariant = "awaiting_variant"

type NodeSyncResult struct {
	NodeID            string              `json:"node_id"`
	NodeName          string              `json:"node_name"`
	OK                bool                `json:"ok"`
	EnvStatus         string              `json:"env_status"`
	DatasetManifests  map[string]string   `json:"dataset_manifests"`
	BaseWeightsSynced int                 `json:"base_weights_synced"`
	Warnings          []string            `json:"warnings"`
	Error             string              `json:"error,omitempty"`
	EnvHash           string              `json:"env_hash,omitempty"`
	EnvHashes         []string            `json:"env_hashes,omitempty"`
	Datasets          []DatasetSyncResult `json:"datasets,omitempty"`
}

type SyncNodeResponse struct {
	ExperimentName string           `json:"experiment_name"`
	Results        []NodeSyncResult `json:"results"`
}

type StatusRequest struct {
	ExperimentName string `json:"experiment_name,omitempty"`
	PlanID         string `json:"plan_id,omitempty"`
	RunID          string `json:"run_id,omitempty"`
	Target         string `json:"target,omitempty"`
}

type CompareRequest struct {
	ExperimentName  string `json:"experiment_name"`
	PlanID          string `json:"plan_id,omitempty"`
	BaselineVariant string `json:"baseline_variant,omitempty"`
	StepName        string `json:"step_name,omitempty"`
	AllRevisions    bool   `json:"all_revisions"`
	// GroupBy and BaselineValue select group-by comparison; BaselineValue numbers are normalized on decode.
	GroupBy       []string       `json:"group_by,omitempty"`
	BaselineValue map[string]any `json:"baseline_value,omitempty"`
	// IncludeArchived adds archived variants to an experiment-wide comparison. A plan comparison always has them.
	IncludeArchived bool `json:"include_archived,omitempty"`
}

type CompareBatchRequest struct {
	CompareRequest
	PlanIDs []string `json:"plan_ids"`
}

func (req CompareBatchRequest) Validate() error {
	if req.PlanID != "" || len(req.PlanIDs) == 0 {
		return fmt.Errorf("%w: plan_ids must be nonempty and cannot be combined with plan_id", domain.ErrInvalidArgument)
	}
	seen := make(map[string]bool)
	for _, id := range req.PlanIDs {
		if strings.TrimSpace(id) == "" || seen[id] {
			return fmt.Errorf("%w: plan_ids must contain distinct nonempty IDs", domain.ErrInvalidArgument)
		}
		seen[id] = true
	}
	return nil
}

type CompareBatchItem struct {
	Query      domain.CompareQuery  `json:"query"`
	EvidenceID string               `json:"evidence_id"`
	Report     domain.CompareReport `json:"report"`
}

type DiffRequest struct {
	ExperimentName string `json:"experiment_name,omitempty"`
	RefA           string `json:"ref_a"`
	RefB           string `json:"ref_b,omitempty"`
}

type PinArtifactRequest struct {
	ArtifactID string `json:"artifact_id,omitempty"`
	RunID      string `json:"run_id,omitempty"`
	Name       string `json:"name,omitempty"`
	Pinned     bool   `json:"pinned"`
}

// PullArtifactRequest asks the Hub to hold its own copy of an artifact.
type PullArtifactRequest struct {
	RunID string `json:"run_id"`
	Name  string `json:"name"`
}

type GCRequest struct {
	RunOutputs       bool   `json:"run_outputs,omitempty"`
	ExperimentName   string `json:"experiment_name,omitempty"`
	OlderThanSeconds int64  `json:"older_than_seconds"`
	Superseded       bool   `json:"superseded"`
	Smoke            bool   `json:"smoke"`
	DryRun           bool   `json:"dry_run"`
}

// LedgerListRequest selects a lightweight ledger index. Zero limit means all rows.
type LedgerListRequest struct {
	ExperimentName  string `json:"experiment_name,omitempty"`
	IncludeArchived bool   `json:"include_archived,omitempty"`
	Limit           int    `json:"limit,omitempty"`
}

type LedgerListResponse struct {
	Items     []LedgerItem `json:"items"`
	Truncated bool         `json:"truncated"`
}

// LedgerItem omits configuration, plan specs, command lines and metrics.
type LedgerItem struct {
	ID              string          `json:"id"`
	ExperimentID    string          `json:"experiment_id,omitempty"`
	Name            string          `json:"name,omitempty"`
	CurrentName     string          `json:"current_name,omitempty"`
	Revision        int             `json:"revision,omitempty"`
	Status          string          `json:"status,omitempty"`
	Scope           domain.RunScope `json:"scope,omitempty"`
	StepName        string          `json:"step_name,omitempty"`
	VariantID       string          `json:"variant_id,omitempty"`
	CreatedByPlanID string          `json:"created_by_plan_id,omitempty"`
	CreatedAt       time.Time       `json:"created_at"`
	ArchivedAt      *time.Time      `json:"archived_at,omitempty"`
}

type ListRunsRequest struct {
	ExperimentName    string          `json:"experiment_name,omitempty"`
	VariantName       string          `json:"variant_name,omitempty"`
	PlanID            string          `json:"plan_id,omitempty"`
	Scope             domain.RunScope `json:"scope,omitempty"`
	StepName          string          `json:"step_name,omitempty"`
	IncludeSuperseded bool            `json:"include_superseded"`
	IncludeScratch    bool            `json:"include_scratch"`
	Limit             int             `json:"limit,omitempty"`
}

type HubBackupManifest struct {
	Version          string    `json:"version"`
	HubHome          string    `json:"hub_home"`
	SchemaVersion    int       `json:"schema_version"`
	CreatedAt        time.Time `json:"created_at"`
	HubDBSHA256      string    `json:"hub_db_sha256"`
	HubDBBytes       int64     `json:"hub_db_bytes"`
	HasCodeBundle    bool      `json:"has_code_bundle"`
	CodeBundleSHA256 string    `json:"code_bundle_sha256,omitempty"`
	CodeBundleBytes  int64     `json:"code_bundle_bytes,omitempty"`
}

type HubHandler interface {
	RunOutputReader
	ListExperiments(context.Context, LedgerListRequest) (LedgerListResponse, error)
	ListVariants(context.Context, LedgerListRequest) (LedgerListResponse, error)
	ListPlans(context.Context, LedgerListRequest) (LedgerListResponse, error)
	ListRunsPage(context.Context, LedgerListRequest) (LedgerListResponse, error)
	Health(ctx context.Context) (HubHealthResponse, error)
	BackupHub(ctx context.Context, dst io.Writer) error
	RegisterNode(ctx context.Context, req RegisterNodeRequest) (domain.Node, error)
	ListNodes(ctx context.Context) ([]domain.Node, error)
	UpsertExperiment(ctx context.Context, req UpsertExperimentRequest) (domain.Experiment, error)
	GetExperiment(ctx context.Context, nameOrID string) (domain.Experiment, error)
	SnapshotVariant(ctx context.Context, req SnapshotVariantRequest) (SnapshotVariantResponse, error)
	GetVariant(ctx context.Context, experimentName, variantName string) (domain.Variant, error)
	ManageLedger(ctx context.Context, req ManageLedgerRequest) (ManageLedgerResponse, error)
	SubmitRun(ctx context.Context, req SubmitRunRequest) (domain.Run, error)
	GetRun(ctx context.Context, runID string) (domain.Run, error)
	CancelRun(ctx context.Context, runID string, req CancelRequest) (domain.Run, error)
	GetRunLogs(ctx context.Context, runID string, req LogsTailRequest) (LogsTailResponse, error)
	SubmitPlan(ctx context.Context, req SubmitPlanRequest) (SubmitPlanResponse, error)
	GetPlan(ctx context.Context, planID string) (PlanDetailResponse, error)
	ControlPlan(ctx context.Context, req ControlPlanRequest) (ControlPlanResponse, error)
	WaitEvent(ctx context.Context, req WaitEventRequest) (WaitEventResponse, error)
	Conclude(ctx context.Context, req ConcludeRequest) (ConcludeResponse, error)
	Brief(ctx context.Context, req BriefRequest) (domain.BriefReport, error)
	ManageNode(ctx context.Context, req ManageNodeRequest) (ManageNodeResponse, error)
	SyncNode(ctx context.Context, req SyncNodeRequest) (SyncNodeResponse, error)
	GetStatus(ctx context.Context, req StatusRequest) (domain.StatusSummary, error)
	CompareBatch(ctx context.Context, req CompareBatchRequest) ([]CompareBatchItem, error)
	Compare(ctx context.Context, req CompareRequest) (domain.CompareReport, error)
	Diff(ctx context.Context, req DiffRequest) (domain.DiffReport, error)
	PinArtifact(ctx context.Context, req PinArtifactRequest) (domain.Artifact, error)
	PullArtifact(ctx context.Context, req PullArtifactRequest) (domain.Artifact, error)
	FetchArtifact(ctx context.Context, runID, name string, dst io.Writer) error
	CheckoutRun(ctx context.Context, runID string, dst io.Writer) error
	RunGC(ctx context.Context, req GCRequest) (domain.GCReport, error)
	ListRuns(ctx context.Context, req ListRunsRequest) ([]domain.Run, error)
	ListArtifacts(ctx context.Context, runID string) ([]domain.Artifact, error)
	OpenWorkspace(ctx context.Context, req OpenWorkspaceRequest) (OpenWorkspaceResponse, error)
	ListWorkspaces(ctx context.Context, experimentName string) (ListWorkspacesResponse, error)
	CloseWorkspace(ctx context.Context, req CloseWorkspaceRequest) (CloseWorkspaceResponse, error)
}
