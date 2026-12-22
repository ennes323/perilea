package mcp

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"slices"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/ennes323/perilea/internal/domain"
	"github.com/ennes323/perilea/internal/transport"
)

type experimentInput struct {
	Name                  string                  `json:"name"`
	RepoPath              string                  `json:"repo_path" jsonschema:"Absolute repository path on the Hub host"`
	Note                  string                  `json:"note,omitempty"`
	EnvSpec               *domain.EnvSpec         `json:"env_spec,omitempty"`
	Datasets              []domain.DatasetSpec    `json:"datasets,omitempty"`
	BaseWeights           []domain.BaseWeightSpec `json:"base_weights,omitempty"`
	ResultFiles           []string                `json:"result_files,omitempty"`
	Env                   map[string]string       `json:"env,omitempty"`
	FingerprintIgnoreArgs []string                `json:"fingerprint_ignore_args,omitempty"`
}

type snapshotInput struct {
	AllowUnsuccessful      bool   `json:"allow_unsuccessful_run,omitempty" jsonschema:"Allow promotion from a run that has not succeeded"`
	ExperimentName         string `json:"experiment_name"`
	VariantName            string `json:"variant_name"`
	ParentVariantName      string `json:"parent_variant_name,omitempty"`
	Note                   string `json:"note,omitempty"`
	CleanOnly              bool   `json:"clean_only,omitempty"`
	MaxUntrackedFileBytes  int64  `json:"max_untracked_file_bytes,omitempty"`
	MaxUntrackedTotalBytes int64  `json:"max_untracked_total_bytes,omitempty"`
	FromRunID              string `json:"from_run_id,omitempty" jsonschema:"Promote a smoke run snapshot"`
	SourceRef              string `json:"source_ref,omitempty" jsonschema:"Snapshot a Git ref instead of the working tree"`
	RepoPath               string `json:"repo_path,omitempty" jsonschema:"Worktree path of the experiment repository on the Hub host; omit to use the experiment repository path"`
}

type smokeInput struct {
	ExperimentName      string                   `json:"experiment_name"`
	BaseVariantName     string                   `json:"base_variant_name,omitempty"`
	StepName            string                   `json:"step_name,omitempty"`
	Kind                string                   `json:"kind,omitempty"`
	NodeName            string                   `json:"node_name,omitempty"`
	Command             []string                 `json:"command" jsonschema:"Command argv"`
	Env                 map[string]string        `json:"env,omitempty"`
	VenvPath            string                   `json:"venv_path,omitempty"`
	GPUIDs              []string                 `json:"gpu_ids,omitempty"`
	GPUs                int                      `json:"gpus,omitempty"`
	GPUMemoryMiB        int64                    `json:"gpu_memory_mib,omitempty" jsonschema:"VRAM to reserve per GPU in MiB (0 reserves whole GPUs exclusively)"`
	GPUPacking          domain.GPUPackingPolicy  `json:"gpu_packing,omitempty" jsonschema:"GPU placement policy when sharing GPUs: auto, spread, or pack"`
	Artifacts           []transport.ArtifactSpec `json:"artifacts,omitempty"`
	ResultFiles         []string                 `json:"result_files,omitempty"`
	StallTimeoutSeconds int64                    `json:"stall_timeout_seconds,omitempty"`
	Priority            int                      `json:"priority,omitempty" jsonschema:"Defaults to 100 when zero or omitted"`
	RepoPath            string                   `json:"repo_path,omitempty" jsonschema:"Worktree path of the experiment repository on the Hub host; omit to use the experiment repository path"`
}

type planInput struct {
	ClientRequestID string          `json:"client_request_id,omitempty" jsonschema:"Idempotency key for plan submission"`
	Spec            domain.PlanSpec `json:"spec"`
	DryRun          bool            `json:"dry_run,omitempty"`
}

// UnmarshalJSON keeps matrix numbers exact; the SDK decodes tool arguments with float64 numbers.
func (in *planInput) UnmarshalJSON(data []byte) error {
	type plain planInput
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.UseNumber()
	decoder.DisallowUnknownFields()
	var input *plain
	if err := decoder.Decode(&input); err != nil {
		return fmt.Errorf("decode plan_submit: %w", err)
	}
	if input == nil {
		return errors.New("plan_submit expects an object")
	}
	if err := decoder.Decode(new(json.RawMessage)); err != io.EOF {
		return errors.New("plan_submit expects one JSON object")
	}
	*in = planInput(*input)
	in.Spec.NormalizeMatrix()
	return nil
}

type controlInput struct {
	Action         transport.ControlAction `json:"action" jsonschema:"One of pause, resume, cancel, retry, mark_lost"`
	PlanID         string                  `json:"plan_id,omitempty"`
	RunID          string                  `json:"run_id,omitempty"`
	SlotID         string                  `json:"slot_id,omitempty"`
	Reason         string                  `json:"reason,omitempty"`
	TimeoutSeconds int                     `json:"timeout_seconds,omitempty"`
}

type logsInput struct {
	RunID     string `json:"run_id"`
	TailLines int    `json:"tail_lines,omitempty"`
	Grep      string `json:"grep,omitempty" jsonschema:"Regular expression to match log lines"`
}

type waitInput struct {
	AfterSeq       int64  `json:"after_seq,omitempty"`
	PlanID         string `json:"plan_id,omitempty"`
	RunID          string `json:"run_id,omitempty"`
	ExperimentID   string `json:"experiment_id,omitempty"`
	TimeoutSeconds int    `json:"timeout_seconds,omitempty" jsonschema:"Defaults to 30 seconds when zero or omitted"`
}

type briefInput struct {
	ExperimentName string `json:"experiment_name"`
	VariantName    string `json:"variant_name,omitempty"`
}

type compareInput struct {
	ExperimentName  string         `json:"experiment_name"`
	PlanID          string         `json:"plan_id,omitempty" jsonschema:"Restrict comparison to runs from this plan"`
	BaselineVariant string         `json:"baseline_variant,omitempty"`
	StepName        string         `json:"step_name,omitempty"`
	AllRevisions    bool           `json:"all_revisions,omitempty"`
	GroupBy         []string       `json:"group_by,omitempty" jsonschema:"Matrix axes to group arms by; other axes are averaged within each group"`
	BaselineValue   map[string]any `json:"baseline_value,omitempty" jsonschema:"Baseline group as axis values; requires group_by"`
	IncludeArchived bool           `json:"include_archived,omitempty" jsonschema:"Include archived variants in an experiment-wide comparison; a plan comparison always includes them"`
}

type ledgerInput struct {
	Action         transport.LedgerAction `json:"action" jsonschema:"One of rename, archive, unarchive, delete"`
	ExperimentName string                 `json:"experiment_name" jsonschema:"Current experiment name"`
	VariantName    string                 `json:"variant_name,omitempty" jsonschema:"Current variant name; omit to act on the experiment"`
	NewName        string                 `json:"new_name,omitempty" jsonschema:"New name; rename only"`
}

// UnmarshalJSON keeps baseline_value numbers exact; the SDK decodes tool arguments with float64 numbers.
func (in *compareInput) UnmarshalJSON(data []byte) error {
	type plain compareInput
	if err := domain.UnmarshalJSONNumbers(data, (*plain)(in)); err != nil {
		return err
	}
	domain.NormalizeVars(in.BaselineValue)
	return nil
}

// Add guidance to the MCP schema without changing the Hub wire type.
type concludeInput struct {
	transport.ConcludeRequest
	ClientRequestID string `json:"client_request_id,omitempty" jsonschema:"Ledger-wide unique ID for this judgment, e.g. <exp>-<var>-<id>. Reuse only for retries."`
}

// UnmarshalJSON keeps compare_query.baseline_value numbers exact.
func (in *concludeInput) UnmarshalJSON(data []byte) error {
	type plain concludeInput
	if err := domain.UnmarshalJSONNumbers(data, (*plain)(in)); err != nil {
		return err
	}
	if in.CompareQuery != nil {
		domain.NormalizeVars(in.CompareQuery.BaselineValue)
	}
	return nil
}

// normalizeGroupByQuery normalizes group_by and rejects baseline_value without group_by.
func normalizeGroupByQuery(groupBy []string, baselineValue map[string]any) ([]string, error) {
	axes, err := domain.NormalizeGroupBy(groupBy)
	if err != nil {
		return nil, err
	}
	if len(axes) == 0 && len(baselineValue) > 0 {
		return nil, fmt.Errorf("%w: baseline_value requires group_by", domain.ErrInvalidArgument)
	}
	return axes, nil
}

// requireGroupByEcho fails when the Hub did not echo the requested group_by, as an older Hub
// would silently ignore the field and return merged averages.
func requireGroupByEcho(want, got []string) error {
	if len(want) == 0 || slices.Equal(want, got) {
		return nil
	}
	return fmt.Errorf("%w: Hub did not apply group_by %v (returned %v); upgrade the Hub",
		domain.ErrPrecondition, want, got)
}

// requireRepoPathSupport fails before any submission when the Hub does not advertise
// repo_path support. An empty repoPath skips the check so older Hubs keep working.
func requireRepoPathSupport(ctx context.Context, client transport.HealthReader, repoPath string) error {
	if repoPath == "" {
		return nil
	}
	return transport.RequireCapability(ctx, client, transport.CapabilityWorktreeRepoPath, "repo_path")
}

type toolClient interface {
	artifactClient
	UpsertExperiment(ctx context.Context, req transport.UpsertExperimentRequest) (domain.Experiment, error)
	SnapshotVariant(ctx context.Context, req transport.SnapshotVariantRequest) (transport.SnapshotVariantResponse, error)
	transport.ConclusionWriter
	ManageLedger(ctx context.Context, req transport.ManageLedgerRequest) (transport.ManageLedgerResponse, error)
	Brief(ctx context.Context, req transport.BriefRequest) (domain.BriefReport, error)
	ManageNode(ctx context.Context, req transport.ManageNodeRequest) (transport.ManageNodeResponse, error)
	SyncNode(ctx context.Context, req transport.SyncNodeRequest) (transport.SyncNodeResponse, error)
	SubmitRun(ctx context.Context, req transport.SubmitRunRequest) (domain.Run, error)
	SubmitPlan(ctx context.Context, req transport.SubmitPlanRequest) (transport.SubmitPlanResponse, error)
	ControlPlan(ctx context.Context, req transport.ControlPlanRequest) (transport.ControlPlanResponse, error)
	GetStatus(ctx context.Context, req transport.StatusRequest) (domain.StatusSummary, error)
	GetRunLogs(ctx context.Context, runID string, req transport.LogsTailRequest) (transport.LogsTailResponse, error)
	WaitEvent(ctx context.Context, req transport.WaitEventRequest) (transport.WaitEventResponse, error)
	Compare(ctx context.Context, req transport.CompareRequest) (domain.CompareReport, error)
	Diff(ctx context.Context, req transport.DiffRequest) (domain.DiffReport, error)
}

func registerTools(server *mcp.Server, client toolClient) {
	addTool(server, "exp_upsert", "Create or update an experiment and its shared configuration.",
		func(ctx context.Context, in experimentInput) (domain.Experiment, error) {
			return client.UpsertExperiment(ctx, transport.UpsertExperimentRequest{Experiment: domain.Experiment{
				Name: in.Name, RepoPath: in.RepoPath, Note: in.Note,
				Config: domain.ExperimentConfig{
					EnvSpec: in.EnvSpec, Datasets: in.Datasets, BaseWeights: in.BaseWeights,
					ResultFiles: in.ResultFiles, Env: in.Env, FingerprintIgnoreArgs: in.FingerprintIgnoreArgs,
				},
			}})
		})
	addTool(server, "variant_snapshot", "Create an immutable variant revision from the working tree, a Git ref, or a smoke run.",
		func(ctx context.Context, in snapshotInput) (transport.SnapshotVariantResponse, error) {
			if err := requireRepoPathSupport(ctx, client, in.RepoPath); err != nil {
				return transport.SnapshotVariantResponse{}, err
			}
			return client.SnapshotVariant(ctx, transport.SnapshotVariantRequest{
				ExperimentName: in.ExperimentName, VariantName: in.VariantName, ParentVariantName: in.ParentVariantName,
				Note: in.Note, CleanOnly: in.CleanOnly, MaxUntrackedFileBytes: in.MaxUntrackedFileBytes,
				MaxUntrackedTotalBytes: in.MaxUntrackedTotalBytes, FromRunID: in.FromRunID, AllowUnsuccessful: in.AllowUnsuccessful, SourceRef: in.SourceRef,
				RepoPath: in.RepoPath,
			})
		})
	addTool(server, "conclude", "Update an experiment or variant note or conclusion, optionally recording a structured judgment "+
		"(decision, rationale, limitations, next_questions). Set evidence_id and compare_query to bind the judgment to the compared evidence. "+
		"Use a ledger-wide unique client_request_id such as <exp>-<var>-<id> and reuse it only for retries. "+
		"Set plan_id to link the judgment to a plan. To continue an earlier judgment, set supersedes_judgment_id, "+
		"transition (initial, maintained, revised, or superseded), and transition_reason. compare_query may carry group_by "+
		"and baseline_value to bind a group-by comparison, and include_archived when the compared evidence included archived variants. "+
		"Set pin_artifacts to the checkpoints that the judgment adopts; they are pinned together with it. "+
		"A checkpoint that exists only on a remote node needs artifact_manage pull first.",
		func(ctx context.Context, in concludeInput) (transport.ConcludeResponse, error) {
			req := in.ConcludeRequest
			req.ClientRequestID = in.ClientRequestID
			if req.CompareQuery != nil {
				groupBy, err := normalizeGroupByQuery(req.CompareQuery.GroupBy, req.CompareQuery.BaselineValue)
				if err != nil {
					return transport.ConcludeResponse{}, err
				}
				query := *req.CompareQuery
				query.GroupBy = groupBy
				req.CompareQuery = &query
				if query.IncludeArchived {
					if err := transport.RequireCapability(ctx, client, transport.CapabilityLedgerLifecycle, "include_archived"); err != nil {
						return transport.ConcludeResponse{}, err
					}
				}
			}
			if len(req.PinArtifacts) > 0 {
				if err := transport.RequireCapability(ctx, client, transport.CapabilityArtifactProtection, "pin_artifacts"); err != nil {
					return transport.ConcludeResponse{}, err
				}
			}
			return transport.ConcludeWithEvidenceCheck(ctx, client, req, requireGroupByEcho)
		})
	addTool(server, "ledger_manage", "Rename, archive, unarchive, or delete an experiment, or a variant when variant_name is set. "+
		"rename keeps the ID, evidence, and past records. archive hides a target and blocks new work. "+
		"delete works only on targets without any reference.",
		func(ctx context.Context, in ledgerInput) (transport.ManageLedgerResponse, error) {
			switch in.Action {
			case transport.LedgerActionRename, transport.LedgerActionArchive, transport.LedgerActionUnarchive, transport.LedgerActionDelete:
			default:
				return transport.ManageLedgerResponse{}, fmt.Errorf("invalid ledger action %q", in.Action)
			}
			if err := transport.RequireCapability(ctx, client, transport.CapabilityLedgerLifecycle, "ledger_manage"); err != nil {
				return transport.ManageLedgerResponse{}, err
			}
			return client.ManageLedger(ctx, transport.ManageLedgerRequest(in))
		})
	addTool(server, "brief", "Return the research handover brief for an experiment or variant, including recorded judgments, "+
		"frozen comparison evidence, code drift, file availability, judgment lineage (transitions and follow-up plans), "+
		"linked plans (with follows_judgment_id and design verification), and open questions.",
		func(ctx context.Context, in briefInput) (domain.BriefReport, error) {
			return client.Brief(ctx, transport.BriefRequest(in))
		})
	addTool(server, "node_manage", "List, register, drain, undrain, or retire worker nodes. update sets max_gpu_runs, the most concurrent GPU runs on a node (0 removes the limit). Use teardown to retrieve artifacts and clean up an ephemeral worker node.",
		func(ctx context.Context, in transport.ManageNodeRequest) (transport.ManageNodeResponse, error) {
			switch in.Action {
			case transport.NodeActionList, transport.NodeActionRegister, transport.NodeActionDrain,
				transport.NodeActionUndrain, transport.NodeActionRetire, transport.NodeActionTeardown, transport.NodeActionUpdate:
				resp, err := client.ManageNode(ctx, in)
				if err == nil && in.Action == transport.NodeActionTeardown && resp.Teardown != nil && resp.Teardown.Deferred {
					message := fmt.Sprintf("node %q teardown deferred", in.Name)
					if stage := resp.Teardown.DeferredStage; stage != "" {
						message += " at " + stage
					}
					if cause := resp.Teardown.Error; cause != "" {
						message += ": " + cause
					}
					return transport.ManageNodeResponse{}, errors.New(message)
				}
				return resp, err
			default:
				return transport.ManageNodeResponse{}, fmt.Errorf("invalid node action %q", in.Action)
			}
		})
	addTool(server, "node_sync", "Sync experiment environments, datasets, and base weights to worker nodes.", client.SyncNode)
	addTool(server, "smoke_run", "Submit a scratch run for quick validation without creating a variant revision.",
		func(ctx context.Context, in smokeInput) (domain.Run, error) {
			if in.Priority == 0 {
				in.Priority = domain.DefaultSmokePriority
			}
			if err := requireRepoPathSupport(ctx, client, in.RepoPath); err != nil {
				return domain.Run{}, err
			}
			return client.SubmitRun(ctx, transport.SubmitRunRequest{
				ExperimentName: in.ExperimentName, BaseVariantName: in.BaseVariantName,
				StepName: in.StepName, Kind: in.Kind, NodeName: in.NodeName,
				Scope: domain.RunScopeScratch, Priority: in.Priority, Command: in.Command,
				Env: in.Env, VenvPath: in.VenvPath, GPUIDs: in.GPUIDs, GPUs: in.GPUs,
				GPUMemoryMiB: in.GPUMemoryMiB, GPUPacking: in.GPUPacking,
				Artifacts: in.Artifacts, ResultFiles: in.ResultFiles, StallTimeoutSeconds: in.StallTimeoutSeconds,
				RepoPath: in.RepoPath,
			})
		})
	addTool(server, "plan_submit", "Submit or preview a plan with a step DAG and experiment matrix. Optional spec.research declares intent "+
		"for design verification: baseline, metrics, side_effect_metrics, and acceptance_criteria with a measurement condition "+
		"(operating point). spec.arms declares named arms (name, code, vars, extra_args) instead of spec.variants (mutually exclusive). "+
		"follows_judgment_id, addresses_questions, and alternative_hypotheses link the plan to earlier judgments.",
		func(ctx context.Context, in planInput) (transport.SubmitPlanResponse, error) {
			return client.SubmitPlan(ctx, transport.SubmitPlanRequest(in))
		})
	addTool(server, "plan_control", "Pause, resume, cancel, retry, or mark a plan or run as lost as applicable.",
		func(ctx context.Context, in controlInput) (transport.ControlPlanResponse, error) {
			switch in.Action {
			case transport.ControlActionPause, transport.ControlActionResume, transport.ControlActionCancel, transport.ControlActionRetry, transport.ControlActionMarkLost:
				return client.ControlPlan(ctx, transport.ControlPlanRequest(in))
			default:
				return transport.ControlPlanResponse{}, fmt.Errorf("invalid plan control action %q", in.Action)
			}
		})
	addTool(server, "status", "Get a global, experiment, plan, or run status and health summary.", client.GetStatus)
	addTool(server, "logs_tail", "Read the end of a run log, optionally filtering by regular expression.",
		func(ctx context.Context, in logsInput) (transport.LogsTailResponse, error) {
			return client.GetRunLogs(ctx, in.RunID, transport.LogsTailRequest{TailLines: in.TailLines, Grep: in.Grep})
		})
	addTool(server, "wait_event", "Wait for events after a cursor. experiment_id accepts an experiment ID or name.",
		func(ctx context.Context, in waitInput) (transport.WaitEventResponse, error) {
			if in.TimeoutSeconds == 0 {
				in.TimeoutSeconds = 30
			}
			return client.WaitEvent(ctx, transport.WaitEventRequest(in))
		})
	addTool(server, "compare", "Compare variant metrics across seeds, with an optional baseline variant. Set group_by to matrix axes to "+
		"compare groups (other axes are averaged) and baseline_value to pick the baseline group; the Hub must echo group_by. The interpretation field reports "+
		"distinct cells apart from repeated observations, paired deltas with leave-one-out sensitivity, null or missing metrics, "+
		"side effects with their operating-point conditions, and limitations to weigh before concluding.",
		func(ctx context.Context, in compareInput) (domain.CompareReport, error) {
			groupBy, err := normalizeGroupByQuery(in.GroupBy, in.BaselineValue)
			if err != nil {
				return domain.CompareReport{}, err
			}
			if in.IncludeArchived {
				if err := transport.RequireCapability(ctx, client, transport.CapabilityLedgerLifecycle, "include_archived"); err != nil {
					return domain.CompareReport{}, err
				}
			}
			report, err := client.Compare(ctx, transport.CompareRequest{
				ExperimentName: in.ExperimentName, PlanID: in.PlanID, BaselineVariant: in.BaselineVariant,
				StepName: in.StepName, AllRevisions: in.AllRevisions,
				GroupBy: groupBy, BaselineValue: in.BaselineValue, IncludeArchived: in.IncludeArchived,
			})
			if err != nil {
				return report, err
			}
			if err := requireGroupByEcho(groupBy, report.GroupBy); err != nil {
				return domain.CompareReport{}, err
			}
			return report, nil
		})
	addTool(server, "variant_diff", "Diff code and configuration between variant revisions or runs.", client.Diff)
	addTool(server, "artifact_manage", "List, pin, unpin, or fetch artifacts, copy a remote artifact to the Hub (pull), or check out a run snapshot on the MCP server host.",
		func(ctx context.Context, in artifactInput) (any, error) {
			return manageArtifact(ctx, client, in)
		})
}
