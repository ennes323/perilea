package mcp

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"regexp"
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
	IgnoreArgs            []string                `json:"ignore_args,omitempty" jsonschema:"Alias of fingerprint_ignore_args"`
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
	Scratch         bool            `json:"scratch,omitempty" jsonschema:"Rehearse the DAG without formal evidence or reuse"`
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
	ForceRelease   bool                    `json:"force_release,omitempty" jsonschema:"Explicitly release unresolved lost-run ownership (mark_lost only)"`
	Action         transport.ControlAction `json:"action" jsonschema:"One of pause, resume, cancel, retry, mark_lost"`
	PlanID         string                  `json:"plan_id,omitempty"`
	RunID          string                  `json:"run_id,omitempty"`
	SlotID         string                  `json:"slot_id,omitempty"`
	Reason         string                  `json:"reason,omitempty"`
	TimeoutSeconds int                     `json:"timeout_seconds,omitempty"`
}

type logsInput struct {
	RunID     string  `json:"run_id"`
	TailLines *int    `json:"tail_lines,omitempty" jsonschema:"Maximum lines (default 100 for logs or 20 for file)"`
	Grep      *string `json:"grep,omitempty" jsonschema:"Regular expression for the run log only"`
	ListFiles bool    `json:"list_files,omitempty" jsonschema:"List files under out/ instead of reading a tail"`
	File      *string `json:"file,omitempty" jsonschema:"Relative path under out/ (up to 64 KiB)"`
	Raw       bool    `json:"raw,omitempty" jsonschema:"Preserve carriage returns in the returned text"`
	Follow    bool    `json:"follow,omitempty" jsonschema:"Streaming is unsupported and true is rejected"`
}

func (in logsInput) read(ctx context.Context, client toolClient) (any, error) {
	if in.Follow {
		return nil, fmt.Errorf("%w: logs_tail does not support follow", domain.ErrInvalidArgument)
	}
	if in.ListFiles {
		if in.File != nil || in.Grep != nil || in.TailLines != nil || in.Raw {
			return nil, fmt.Errorf("%w: list_files cannot be combined with file, grep, tail_lines or raw", domain.ErrInvalidArgument)
		}
		return client.ListRunOutputs(ctx, in.RunID)
	}
	var req transport.LogsTailRequest
	if in.TailLines != nil {
		req.TailLines = *in.TailLines
	}
	if in.File != nil {
		if in.Grep != nil {
			return nil, fmt.Errorf("%w: file cannot be combined with grep", domain.ErrInvalidArgument)
		}
		query := transport.RunOutputTailRequest{Path: *in.File, TailLines: req.TailLines}
		if err := query.Validate(); err != nil {
			return nil, err
		}
		result, err := client.TailRunOutput(ctx, in.RunID, query)
		if err == nil && !in.Raw {
			result.Content = transport.FoldCarriageReturns(result.Content)
		}
		return result, err
	}
	var filter *regexp.Regexp
	if in.Grep != nil {
		req.Grep = *in.Grep
		if req.Grep != "" {
			var err error
			filter, err = regexp.Compile(req.Grep)
			if err != nil {
				return nil, fmt.Errorf("%w: grep: %v", domain.ErrInvalidArgument, err)
			}
		}
	}
	result, err := client.GetRunLogs(ctx, in.RunID, req)
	if err == nil && !in.Raw {
		result.Lines = slices.Clone(result.Lines)
		for i, line := range result.Lines {
			result.Lines[i] = transport.FoldCarriageReturnsMatching(line, filter)
		}
	}
	return result, err
}

type waitInput struct {
	AfterSeq       int64  `json:"after_seq,omitempty"`
	PlanID         string `json:"plan_id,omitempty"`
	RunID          string `json:"run_id,omitempty"`
	ExperimentID   string `json:"experiment_id,omitempty"`
	TimeoutSeconds int    `json:"timeout_seconds,omitempty" jsonschema:"Defaults to 30 seconds when zero or omitted"`
	Payload        string `json:"payload,omitempty" jsonschema:"summary (default) or full"`
	Limit          int    `json:"limit,omitempty" jsonschema:"Maximum events, zero means unlimited. Continue after last_seq while has_more is true, even if terminal."`
}

type ledgerListInput struct {
	Kind            string `json:"kind" jsonschema:"One of experiments, variants, plans, runs"`
	ExperimentName  string `json:"experiment_name,omitempty" jsonschema:"Required for variants, optional for plans and runs, omit for experiments"`
	IncludeArchived bool   `json:"include_archived,omitempty"`
	Limit           int    `json:"limit,omitempty" jsonschema:"Maximum items, zero means unlimited"`
}

type briefInput struct {
	ExperimentName string `json:"experiment_name"`
	VariantName    string `json:"variant_name,omitempty"`
	Detail         string `json:"detail,omitempty" jsonschema:"summary (default) or full"`
	JudgmentID     string `json:"judgment_id,omitempty" jsonschema:"Return only this judgment in full detail"`
}

type compareInput struct {
	PlanIDs         []string       `json:"plan_ids,omitempty" jsonschema:"Independent comparisons in this order. Excludes plan_id."`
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
	Supersedes           *string `json:"supersedes,omitempty" jsonschema:"Alias of supersedes_judgment_id"`
	SupersedesJudgmentID *string `json:"supersedes_judgment_id,omitempty"`
	ClientRequestID      string  `json:"client_request_id,omitempty" jsonschema:"Ledger-wide unique ID for this judgment, e.g. <exp>-<var>-<id>. Reuse only for retries."`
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
	transport.RunOutputReader
	artifactClient
	UpsertExperiment(ctx context.Context, req transport.UpsertExperimentRequest) (domain.Experiment, error)
	SnapshotVariant(ctx context.Context, req transport.SnapshotVariantRequest) (transport.SnapshotVariantResponse, error)
	transport.ConclusionWriter
	ListExperiments(context.Context, transport.LedgerListRequest) (transport.LedgerListResponse, error)
	ListVariants(context.Context, transport.LedgerListRequest) (transport.LedgerListResponse, error)
	ListPlans(context.Context, transport.LedgerListRequest) (transport.LedgerListResponse, error)
	ListRunsPage(context.Context, transport.LedgerListRequest) (transport.LedgerListResponse, error)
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
	CompareBatch(ctx context.Context, req transport.CompareBatchRequest) ([]transport.CompareBatchItem, error)
	Compare(ctx context.Context, req transport.CompareRequest) (domain.CompareReport, error)
	Diff(ctx context.Context, req transport.DiffRequest) (domain.DiffReport, error)
}

func registerTools(server *mcp.Server, client toolClient) {
	// HubClient checks scratch and conclude capabilities at the HTTP
	// boundary. Embedded handlers need the same check before invocation.
	_, checksWrites := client.(*transport.HubClient)
	addTool(server, destructive, "exp_upsert", "Create or update an experiment and its shared configuration.",
		func(ctx context.Context, in experimentInput) (domain.Experiment, error) {
			if in.IgnoreArgs != nil {
				if in.FingerprintIgnoreArgs != nil && !slices.Equal(in.IgnoreArgs, in.FingerprintIgnoreArgs) {
					return domain.Experiment{}, fmt.Errorf("%w: conflicting ignore_args and fingerprint_ignore_args; use one spelling", domain.ErrInvalidArgument)
				}
				in.FingerprintIgnoreArgs = in.IgnoreArgs
			}
			return client.UpsertExperiment(ctx, transport.UpsertExperimentRequest{Experiment: domain.Experiment{
				Name: in.Name, RepoPath: in.RepoPath, Note: in.Note,
				Config: domain.ExperimentConfig{
					EnvSpec: in.EnvSpec, Datasets: in.Datasets, BaseWeights: in.BaseWeights,
					ResultFiles: in.ResultFiles, Env: in.Env, FingerprintIgnoreArgs: in.FingerprintIgnoreArgs,
				},
			}})
		})
	addTool(server, destructive, "variant_snapshot", "Create an immutable variant revision from the working tree, a Git ref, or a smoke run.",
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
	addTool(server, destructive, "conclude", "Update an experiment or variant note or conclusion, optionally recording a structured judgment "+
		"(decision, rationale, limitations, next_questions). Set evidence_id and compare_query to bind the judgment to the compared evidence. "+
		"Use a ledger-wide unique client_request_id such as <exp>-<var>-<id> and reuse it only for retries. "+
		"Set plan_id to link the judgment to a plan. To continue an earlier judgment, set supersedes_judgment_id, "+
		"transition (initial, maintained, revised, or superseded), and transition_reason. compare_query may carry group_by "+
		"and baseline_value to bind a group-by comparison, and include_archived when the compared evidence included archived variants. "+
		"Set pin_artifacts to the checkpoints that the judgment adopts; they are pinned together with it. "+
		"A checkpoint that exists only on a remote node needs artifact_manage pull first. "+
		"Use more_evidence for up to seven additional {compare_query, evidence_id} references in this experiment.",
		func(ctx context.Context, in concludeInput) (transport.ConcludeResponse, error) {
			req := in.ConcludeRequest
			if in.Supersedes != nil && in.SupersedesJudgmentID != nil && *in.Supersedes != *in.SupersedesJudgmentID {
				return transport.ConcludeResponse{}, fmt.Errorf("%w: conflicting supersedes and supersedes_judgment_id; use one spelling", domain.ErrInvalidArgument)
			}
			if id := cmp.Or(in.Supersedes, in.SupersedesJudgmentID); id != nil {
				req.SupersedesJudgmentID = *id
			}
			req.ClientRequestID = in.ClientRequestID
			for i := range req.MoreEvidence {
				q, err := req.MoreEvidence[i].ResolveQuery()
				if err != nil {
					return transport.ConcludeResponse{}, err
				}
				if q != nil {
					axes, err := normalizeGroupByQuery(q.GroupBy, q.BaselineValue)
					if err != nil {
						return transport.ConcludeResponse{}, err
					}
					q.GroupBy = axes
					domain.NormalizeVars(q.BaselineValue)
				}
			}
			if req.CompareQuery != nil {
				groupBy, err := normalizeGroupByQuery(req.CompareQuery.GroupBy, req.CompareQuery.BaselineValue)
				if err != nil {
					return transport.ConcludeResponse{}, err
				}
				query := *req.CompareQuery
				query.GroupBy = groupBy
				req.CompareQuery = &query
			}
			if !checksWrites {
				if err := transport.RequireConcludeCapabilities(ctx, client, req); err != nil {
					return transport.ConcludeResponse{}, err
				}
			}
			return transport.ConcludeWithEvidenceCheck(ctx, client, req, requireGroupByEcho)
		})
	addTool(server, readOnly, "ledger_list", "List lightweight ledger entries in stable order. A truncated result has more items beyond the limit.",
		func(ctx context.Context, in ledgerListInput) (transport.LedgerListResponse, error) {
			req := transport.LedgerListRequest{ExperimentName: in.ExperimentName, IncludeArchived: in.IncludeArchived, Limit: in.Limit}
			if req.Limit < 0 {
				return transport.LedgerListResponse{}, fmt.Errorf("%w: limit must be nonnegative", domain.ErrInvalidArgument)
			}
			var list func(context.Context, transport.LedgerListRequest) (transport.LedgerListResponse, error)
			switch in.Kind {
			case "experiments":
				if req.ExperimentName != "" {
					return transport.LedgerListResponse{}, fmt.Errorf("%w: omit experiment_name for experiments", domain.ErrInvalidArgument)
				}
				list = client.ListExperiments
			case "variants":
				if req.ExperimentName == "" {
					return transport.LedgerListResponse{}, fmt.Errorf("%w: experiment_name is required for variants", domain.ErrInvalidArgument)
				}
				list = client.ListVariants
			case "plans":
				list = client.ListPlans
			case "runs":
				list = client.ListRunsPage
			default:
				return transport.LedgerListResponse{}, fmt.Errorf("%w: kind must be experiments, variants, plans or runs", domain.ErrInvalidArgument)
			}
			if req.IncludeArchived {
				if err := transport.RequireCapability(ctx, client, transport.CapabilityLedgerLifecycle, "include_archived"); err != nil {
					return transport.LedgerListResponse{}, err
				}
			}
			return list(ctx, req)
		})
	addTool(server, destructive, "ledger_manage", "Rename, archive, unarchive, or delete an experiment, or a variant when variant_name is set. "+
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
	addTool(server, readOnly, "brief", "Return the research handover brief for an experiment or variant, including recorded judgments, "+
		"frozen comparison evidence, code drift, file availability, judgment lineage (transitions and follow-up plans), "+
		"linked plans (with follows_judgment_id and design verification), and open questions.",
		func(ctx context.Context, in briefInput) (domain.BriefReport, error) {
			in.Detail = cmp.Or(in.Detail, "summary")
			if in.Detail != "summary" && in.Detail != "full" {
				return domain.BriefReport{}, fmt.Errorf("%w: detail must be summary or full", domain.ErrInvalidArgument)
			}
			report, err := client.Brief(ctx, transport.BriefRequest(in))
			if err == nil && in.JudgmentID != "" && (len(report.History) != 1 || report.History[0].Record.ID != in.JudgmentID || report.LatestJudgment != nil) {
				return domain.BriefReport{}, fmt.Errorf("%w: Hub did not select judgment_id %q; upgrade the Hub", domain.ErrPrecondition, in.JudgmentID)
			}
			return report, err
		})
	addTool(server, destructive, "node_manage", "List, register, drain, undrain, or retire worker nodes. update sets max_gpu_runs, the most concurrent GPU runs on a node (0 removes the limit). Use teardown to retrieve artifacts and clean up an ephemeral worker node.",
		func(ctx context.Context, in transport.ManageNodeRequest) (transport.ManageNodeResponse, error) {
			switch in.Action {
			case transport.NodeActionList, transport.NodeActionRegister, transport.NodeActionDrain,
				transport.NodeActionUndrain, transport.NodeActionRetire, transport.NodeActionTeardown, transport.NodeActionUpdate:
				return client.ManageNode(ctx, in)
			default:
				return transport.ManageNodeResponse{}, fmt.Errorf("invalid node action %q", in.Action)
			}
		})
	addTool(server, destructive, "node_sync", "Sync experiment environments, datasets, and base weights to worker nodes.", client.SyncNode)
	addTool(server, destructive, "smoke_run", "Submit a scratch run for quick validation without creating a variant revision.",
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
	addTool(server, destructive, "plan_submit", "Submit or preview a plan with a step DAG and experiment matrix. Optional spec.research declares intent "+
		"for design verification: baseline, metrics, side_effect_metrics, and acceptance_criteria with a measurement condition "+
		"(operating point). spec.arms declares named arms (name, code, vars, extra_args) instead of spec.variants (mutually exclusive). "+
		"follows_judgment_id, addresses_questions, and alternative_hypotheses link the plan to earlier judgments.",
		func(ctx context.Context, in planInput) (transport.SubmitPlanResponse, error) {
			if in.Scratch && !checksWrites {
				if err := transport.RequireCapability(ctx, client, transport.CapabilityScratchDAGPlans, "scratch"); err != nil {
					return transport.SubmitPlanResponse{}, err
				}
			}
			if err := transport.RequirePlanCapabilities(ctx, client, in.Spec); err != nil {
				return transport.SubmitPlanResponse{}, err
			}
			return client.SubmitPlan(ctx, transport.SubmitPlanRequest(in))
		})
	addTool(server, destructive, "plan_control", "Pause, resume, cancel, retry, or mark a plan or run as lost as applicable.",
		func(ctx context.Context, in controlInput) (transport.ControlPlanResponse, error) {
			switch in.Action {
			case transport.ControlActionPause, transport.ControlActionResume, transport.ControlActionCancel, transport.ControlActionRetry, transport.ControlActionMarkLost:
				if in.ForceRelease {
					if err := transport.RequireCapability(ctx, client, transport.CapabilityLostForceRelease, "force_release"); err != nil {
						return transport.ControlPlanResponse{}, err
					}
				}
				return client.ControlPlan(ctx, transport.ControlPlanRequest(in))
			default:
				return transport.ControlPlanResponse{}, fmt.Errorf("invalid plan control action %q", in.Action)
			}
		})
	addTool(server, readOnly, "status", "Get a global, experiment, plan, or run status and health summary.",
		func(ctx context.Context, req transport.StatusRequest) (domain.StatusSummary, error) {
			return domain.ResolveStatus(domain.StatusSelector(req), func(sel domain.StatusSelector) (domain.StatusSummary, error) {
				return client.GetStatus(ctx, transport.StatusRequest(sel))
			})
		})
	addTool(server, readOnly, "logs_tail", "Read a run log, or list and tail non-evidence files under out/. Carriage-return progress frames are folded unless raw is true.",
		func(ctx context.Context, in logsInput) (any, error) {
			return in.read(ctx, client)
		})
	addTool(server, readOnly, "wait_event", "Wait for events after a cursor. experiment_id accepts an experiment ID or name.",
		func(ctx context.Context, in waitInput) (transport.WaitEventResponse, error) {
			if in.TimeoutSeconds == 0 {
				in.TimeoutSeconds = 30
			}
			in.Payload = cmp.Or(in.Payload, "summary")
			if in.Payload != "summary" && in.Payload != "full" {
				return transport.WaitEventResponse{}, fmt.Errorf("%w: payload must be summary or full", domain.ErrInvalidArgument)
			}
			if in.Limit < 0 {
				return transport.WaitEventResponse{}, fmt.Errorf("%w: limit must be nonnegative", domain.ErrInvalidArgument)
			}
			return client.WaitEvent(ctx, transport.WaitEventRequest(in))
		})
	addTool(server, readOnly, "compare", "Compare variant metrics across seeds. Use plan_ids for independent ordered reports with their exact queries. Set group_by to matrix axes to "+
		"compare groups (other axes are averaged) and baseline_value to pick the baseline group; the Hub must echo group_by. The interpretation field reports "+
		"distinct cells apart from repeated observations, paired deltas with leave-one-out sensitivity, null or missing metrics, "+
		"side effects with their operating-point conditions, and limitations to weigh before concluding.",
		func(ctx context.Context, in compareInput) (any, error) {
			groupBy, err := normalizeGroupByQuery(in.GroupBy, in.BaselineValue)
			if err != nil {
				return domain.CompareReport{}, err
			}
			if in.IncludeArchived {
				if err := transport.RequireCapability(ctx, client, transport.CapabilityLedgerLifecycle, "include_archived"); err != nil {
					return domain.CompareReport{}, err
				}
			}
			req := transport.CompareRequest{
				ExperimentName: in.ExperimentName, PlanID: in.PlanID, BaselineVariant: in.BaselineVariant,
				StepName: in.StepName, AllRevisions: in.AllRevisions,
				GroupBy: groupBy, BaselineValue: in.BaselineValue, IncludeArchived: in.IncludeArchived,
			}
			if in.PlanIDs != nil {
				batch := transport.CompareBatchRequest{CompareRequest: req, PlanIDs: in.PlanIDs}
				if err := batch.Validate(); err != nil {
					return nil, err
				}
				return client.CompareBatch(ctx, batch)
			}
			report, err := client.Compare(ctx, req)
			if err != nil {
				return report, err
			}
			if err := requireGroupByEcho(groupBy, report.GroupBy); err != nil {
				return domain.CompareReport{}, err
			}
			return report, nil
		})
	addTool(server, readOnly, "variant_diff", "Diff code and configuration between variant revisions or runs.", client.Diff)
	addTool(server, destructive, "artifact_manage", "List, pin, unpin, or fetch artifacts, copy a remote artifact to the Hub (pull), or check out a run snapshot on the MCP server host.",
		func(ctx context.Context, in artifactInput) (any, error) {
			return manageArtifact(ctx, client, in)
		})
}
