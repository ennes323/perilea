package cli

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"github.com/spf13/cobra"
	"gopkg.in/yaml.v3"

	"github.com/ennes323/perilea/internal/domain"
	"github.com/ennes323/perilea/internal/transport"
)

type hubCLI struct {
	home       string
	jsonOutput bool
}

func (c *hubCLI) commands() []*cobra.Command {
	var register transport.RegisterNodeRequest
	var mode string
	registerCmd := &cobra.Command{
		Use:   "register <name>",
		Short: "Register a Worker node",
		Args:  cobra.ExactArgs(1),
		RunE: c.action(func(ctx context.Context, client *transport.HubClient, args []string) (any, error) {
			register.Name, register.Mode = args[0], domain.NodeMode(mode)
			if register.Mode != domain.NodeModeEphemeral && strings.TrimSpace(register.WorkRoot) == "" {
				return nil, invalidArg("--work-root is required for local and persistent nodes")
			}
			if register.Mode.IsRemote() {
				return client.ManageNode(ctx, transport.ManageNodeRequest{
					Action:    transport.NodeActionRegister,
					Name:      register.Name,
					Mode:      register.Mode,
					WorkRoot:  register.WorkRoot,
					SSHTarget: register.SSHTarget,
				})
			}
			return client.RegisterNode(ctx, register)
		}),
	}
	registerCmd.Flags().StringVar(&mode, "mode", string(domain.NodeModeLocal), "Node mode")
	registerCmd.Flags().StringVar(&register.WorkRoot, "work-root", "", "Worker root directory (required for local and persistent nodes)")
	registerCmd.Flags().StringVar(&register.SSHTarget, "ssh-target", "", "Worker SSH target")

	nodes := &cobra.Command{Use: "node", Short: "Manage Worker nodes"}
	nodes.AddCommand(registerCmd, &cobra.Command{
		Use:   "list",
		Short: "List Worker nodes",
		Args:  cobra.NoArgs,
		RunE: c.action(func(ctx context.Context, client *transport.HubClient, _ []string) (any, error) {
			return client.ListNodes(ctx)
		}),
	})
	nodes.AddCommand(c.nodeCommands()...)

	var exp domain.Experiment
	var env, datasets, datasetExcludes, weights, fingerprintIgnoreArgs []string
	var python, envProject, expFile string
	upsert := &cobra.Command{
		Use:   "upsert <name>",
		Short: "Create or update an experiment",
		Args:  cobra.ExactArgs(1),
		RunE: c.hubAction(func(cmd *cobra.Command, client *transport.HubClient, args []string) (any, error) {
			flags := cmd.Flags()
			if flags.Changed("file") {
				for _, flag := range []string{"repo", "note", "result-file", "env", "python", "env-project", "dataset", "dataset-exclude", "base-weight", "ignore-arg", "fingerprint-ignore-arg"} {
					if flags.Changed(flag) {
						return nil, invalidArg("--file cannot be combined with individual experiment flags (got --%s)", flag)
					}
				}
				experiment, err := readExperiment(expFile, cmd.InOrStdin(), args[0])
				if err != nil {
					return nil, err
				}
				return upsertExperiment(cmd.Context(), client, experiment)
			}
			if !flags.Changed("repo") {
				return nil, fmt.Errorf(`%w: required flag(s) "repo" not set`, domain.ErrInvalidArgument)
			}
			if exp.RepoPath == "" {
				return nil, fmt.Errorf("%w: experiment name and repository path are required", domain.ErrInvalidArgument)
			}
			experiment := exp
			if flags.Changed("fingerprint-ignore-arg") {
				if flags.Changed("ignore-arg") && !slices.Equal(exp.Config.FingerprintIgnoreArgs, fingerprintIgnoreArgs) {
					return nil, fmt.Errorf("%w: conflicting --ignore-arg and --fingerprint-ignore-arg; use one spelling", domain.ErrInvalidArgument)
				}
				experiment.Config.FingerprintIgnoreArgs = fingerprintIgnoreArgs
			}
			experiment.Name = args[0]
			if flags.Changed("python") || flags.Changed("env-project") {
				experiment.Config.EnvSpec = &domain.EnvSpec{Python: python, ProjectPath: envProject}
			}
			if len(env) > 0 {
				experiment.Config.Env = make(map[string]string, len(env))
			}
			for _, entry := range env {
				key, value, err := splitAssignment("env", entry)
				if err != nil {
					return nil, err
				}
				experiment.Config.Env[key] = value
			}
			for _, entry := range datasets {
				name, path, err := splitAssignment("dataset", entry)
				if err != nil {
					return nil, err
				}
				experiment.Config.Datasets = append(experiment.Config.Datasets, domain.DatasetSpec{Name: name, Path: path})
			}
			for _, entry := range datasetExcludes {
				name, pattern, ok := strings.Cut(entry, "=")
				if !ok || strings.TrimSpace(name) == "" || pattern == "" {
					return nil, invalidArg("expected --dataset-exclude name=pattern, got %q", entry)
				}
				index := slices.IndexFunc(experiment.Config.Datasets, func(dataset domain.DatasetSpec) bool {
					return dataset.Name == name
				})
				if index < 0 {
					return nil, invalidArg("--dataset-exclude names undeclared dataset %q (declare it with --dataset)", name)
				}
				dataset := &experiment.Config.Datasets[index]
				dataset.Exclude = append(dataset.Exclude, pattern)
			}
			for _, entry := range weights {
				name, path, err := splitAssignment("base-weight", entry)
				if err != nil {
					return nil, err
				}
				experiment.Config.BaseWeights = append(experiment.Config.BaseWeights, domain.BaseWeightSpec{Name: name, Path: path})
			}
			return upsertExperiment(cmd.Context(), client, experiment)
		}),
	}
	expFlags := upsert.Flags()
	expFlags.StringVar(&expFile, "file", "", "YAML or JSON experiment declaration (use - for standard input)")
	expFlags.StringVar(&exp.RepoPath, "repo", "", "Repository path on the Hub (required without --file)")
	expFlags.StringVar(&exp.Note, "note", "", "Experiment note")
	expFlags.StringArrayVar(&exp.Config.ResultFiles, "result-file", nil, "Result file to collect, repeatable")
	expFlags.StringArrayVar(&env, "env", nil, "Environment variable as KEY=VALUE, repeatable")
	expFlags.StringVar(&python, "python", "", "Python executable path")
	expFlags.StringVar(&envProject, "env-project", "", "Environment project path relative to the repository")
	expFlags.StringArrayVar(&datasets, "dataset", nil, "Dataset as name=path, repeatable")
	expFlags.StringArrayVar(&datasetExcludes, "dataset-exclude", nil, "Dataset exclude rule as name=pattern, repeatable")
	expFlags.StringArrayVar(&weights, "base-weight", nil, "Base weight as name=path, repeatable")
	expFlags.StringArrayVar(&exp.Config.FingerprintIgnoreArgs, "ignore-arg", nil, "Exclude an argument from run fingerprints, repeatable")
	expFlags.StringArrayVar(&fingerprintIgnoreArgs, "fingerprint-ignore-arg", nil, "Alias of --ignore-arg, repeatable")
	experiments := &cobra.Command{Use: "exp", Short: "Manage experiments"}
	experiments.AddCommand(upsert, c.ledgerList("list", "experiments", cobra.NoArgs, (*transport.HubClient).ListExperiments))
	experiments.AddCommand(c.ledgerCommands(false)...)

	var snapshot transport.SnapshotVariantRequest
	var repoPath string
	snapshotCmd := &cobra.Command{
		Use:   "snapshot <exp>/<var>",
		Short: "Snapshot an experiment variant",
		Args:  cobra.ExactArgs(1),
		RunE: c.action(func(ctx context.Context, client *transport.HubClient, args []string) (any, error) {
			exp, variant, err := splitVariant(args[0])
			if err != nil {
				return nil, err
			}
			req := snapshot
			req.ExperimentName, req.VariantName = exp, variant
			if req.FromRunID != "" && repoPath != "" {
				return nil, fmt.Errorf("%w: --repo-path cannot be combined with --from-run", domain.ErrInvalidArgument)
			}
			if req.RepoPath, err = resolveRepoPath(ctx, client, exp, repoPath, req.FromRunID == ""); err != nil {
				return nil, err
			}
			if req.RepoPath != "" {
				if err := client.RequireCapability(ctx, transport.CapabilityWorktreeRepoPath); err != nil {
					return nil, err
				}
			}
			return client.SnapshotVariant(ctx, req)
		}),
	}
	snapshotFlags := snapshotCmd.Flags()
	snapshotFlags.StringVar(&snapshot.ParentVariantName, "parent", "", "Parent variant name")
	snapshotFlags.StringVar(&snapshot.Note, "note", "", "Variant note")
	snapshotFlags.BoolVar(&snapshot.CleanOnly, "clean-only", false, "Require a clean worktree")
	snapshotFlags.Int64Var(&snapshot.MaxUntrackedFileBytes, "max-untracked-file-bytes", 0, "Maximum bytes per untracked file")
	snapshotFlags.Int64Var(&snapshot.MaxUntrackedTotalBytes, "max-untracked-total-bytes", 0, "Maximum total bytes of untracked files")
	snapshotFlags.BoolVar(&snapshot.AllowUnsuccessful, "allow-unsuccessful", false, "Allow --from-run to promote a run that has not succeeded")
	snapshotFlags.StringVar(&snapshot.FromRunID, "from-run", "", "Snapshot the code from a run")
	snapshotFlags.StringVar(&snapshot.SourceRef, "ref", "", "Snapshot the code from a Git ref")
	snapshotFlags.StringVar(&repoPath, "repo-path", "", "Worktree of the experiment repository to snapshot (default: the worktree containing the current directory)")
	snapshotCmd.MarkFlagsMutuallyExclusive("from-run", "ref")
	variants := &cobra.Command{Use: "variant", Short: "Manage experiment variants"}
	variants.AddCommand(snapshotCmd, c.ledgerList("list <exp>", "variants", cobra.ExactArgs(1), (*transport.HubClient).ListVariants))
	variants.AddCommand(c.ledgerCommands(true)...)

	health := &cobra.Command{
		Use:   "health",
		Short: "Check Hub health",
		Args:  cobra.NoArgs,
		RunE: c.action(func(ctx context.Context, client *transport.HubClient, _ []string) (any, error) {
			return client.Health(ctx)
		}),
	}
	var cancelReq transport.CancelRequest
	cancel := &cobra.Command{
		Use:   "cancel <run-id>",
		Short: "Cancel a run",
		Args:  cobra.ExactArgs(1),
		RunE: c.action(func(ctx context.Context, client *transport.HubClient, args []string) (any, error) {
			return client.CancelRun(ctx, args[0], cancelReq)
		}),
	}
	cancel.Flags().IntVar(&cancelReq.TimeoutSeconds, "timeout", 30, "Seconds to wait before forcing termination")
	return []*cobra.Command{
		health, c.backup(), nodes, experiments, variants, c.workspace(), c.submit(false), c.submit(true), c.status(), cancel, c.logs(), c.plan(), c.waitEvent(),
		c.conclude(), c.brief(), c.compare(), c.diff(), c.checkout(), c.artifacts(), c.gc(),
	}
}

type listLedgerPage func(*transport.HubClient, context.Context, transport.LedgerListRequest) (transport.LedgerListResponse, error)

func (c *hubCLI) ledgerList(use, kind string, validate cobra.PositionalArgs, list listLedgerPage) *cobra.Command {
	var req transport.LedgerListRequest
	cmd := &cobra.Command{
		Use:   use,
		Short: "List " + kind,
		Args:  validate,
		RunE: c.action(func(ctx context.Context, client *transport.HubClient, args []string) (any, error) {
			if req.Limit < 0 {
				return nil, fmt.Errorf("%w: --limit must be nonnegative", domain.ErrInvalidArgument)
			}
			if len(args) > 0 {
				req.ExperimentName = args[0]
			}
			if req.IncludeArchived {
				if err := client.RequireCapability(ctx, transport.CapabilityLedgerLifecycle); err != nil {
					return nil, err
				}
			}
			return list(client, ctx, req)
		}),
	}
	cmd.Flags().BoolVar(&req.IncludeArchived, "include-archived", false, "Include archived ledger entries")
	cmd.Flags().IntVar(&req.Limit, "limit", 0, "Maximum items to return (0 for all)")
	return cmd
}

// ledgerCommands builds rename, archive, unarchive, and delete for experiments or variants.
func (c *hubCLI) ledgerCommands(variant bool) []*cobra.Command {
	kind, target := "an experiment", "<exp>"
	if variant {
		kind, target = "a variant", "<exp>/<var>"
	}
	var commands []*cobra.Command
	for _, operation := range []struct {
		action transport.LedgerAction
		short  string
	}{
		{transport.LedgerActionRename, "Rename %s; its ID and records stay"},
		{transport.LedgerActionArchive, "Archive %s: hide it and block new work"},
		{transport.LedgerActionUnarchive, "Restore %s from the archive"},
		{transport.LedgerActionDelete, "Delete %s that nothing references"},
	} {
		use, args := string(operation.action)+" "+target, 1
		if operation.action == transport.LedgerActionRename {
			use, args = use+" <new-name>", 2
		}
		commands = append(commands, &cobra.Command{
			Use:   use,
			Short: fmt.Sprintf(operation.short, kind),
			Args:  cobra.ExactArgs(args),
			RunE: c.action(func(ctx context.Context, client *transport.HubClient, args []string) (any, error) {
				req := transport.ManageLedgerRequest{Action: operation.action, ExperimentName: args[0]}
				if variant {
					var err error
					if req.ExperimentName, req.VariantName, err = splitVariant(args[0]); err != nil {
						return nil, err
					}
				}
				if len(args) == 2 {
					req.NewName = args[1]
				}
				if err := client.RequireCapability(ctx, transport.CapabilityLedgerLifecycle); err != nil {
					return nil, err
				}
				return client.ManageLedger(ctx, req)
			}),
		})
	}
	return commands
}

func (c *hubCLI) submit(smoke bool) *cobra.Command {
	run := transport.SubmitRunRequest{Scope: domain.RunScopeMatrix}
	var matrix, env, artifacts []string
	var repoPath string
	cmd := &cobra.Command{
		Use:   "run <exp>/<var> -- <cmd...>",
		Short: "Submit a run for a saved variant",
		Args: func(cmd *cobra.Command, args []string) error {
			if cmd.ArgsLenAtDash() != 1 || len(args) < 2 || args[1] == "" {
				return fmt.Errorf("provide one target and a command after --")
			}
			return nil
		},
		RunE: c.action(func(ctx context.Context, client *transport.HubClient, args []string) (any, error) {
			req := run
			if req.GPUMemoryMiB < 0 {
				return nil, invalidArg("--gpu-memory-mib must be nonnegative, got %d", req.GPUMemoryMiB)
			}
			if req.GPUMemoryMiB > 0 && req.GPUs == 0 && len(req.GPUIDs) == 0 {
				return nil, invalidArg("--gpu-memory-mib requires --gpus >= 1 or --gpu")
			}
			if req.GPUPacking != "" && !req.GPUPacking.Valid() {
				return nil, invalidArg("invalid --gpu-packing %q (expected auto, spread, or pack)", req.GPUPacking)
			}
			req.ExperimentName = args[0]
			if smoke && req.Priority == 0 {
				req.Priority = domain.DefaultSmokePriority
			}
			if !smoke {
				exp, variant, err := splitVariant(args[0])
				if err != nil {
					return nil, err
				}
				req.ExperimentName, req.VariantName = exp, variant
				if len(matrix) > 0 {
					req.MatrixVars = make(map[string]any, len(matrix))
				}
				for _, entry := range matrix {
					key, raw, err := splitAssignment("matrix", entry)
					if err != nil {
						return nil, err
					}
					value := any(raw)
					if literal := strings.TrimSpace(raw); literal == "true" || literal == "false" {
						value = literal == "true"
					} else if literal != "" && (literal[0] == '-' || literal[0] >= '0' && literal[0] <= '9') && json.Valid([]byte(literal)) {
						value = json.Number(literal)
					}
					req.MatrixVars[key] = value
				}
			}
			if len(env) > 0 {
				req.Env = make(map[string]string, len(env))
			}
			for _, entry := range env {
				key, value, err := splitAssignment("env", entry)
				if err != nil {
					return nil, err
				}
				req.Env[key] = value
			}
			for _, entry := range artifacts {
				name, path, err := splitAssignment("artifact", entry)
				if err != nil {
					return nil, err
				}
				if strings.TrimSpace(path) == "" {
					return nil, invalidArg("expected --artifact name=path with a non-empty path, got %q", entry)
				}
				req.Artifacts = append(req.Artifacts, transport.ArtifactSpec{Name: name, Path: path})
			}
			req.Command = args[1:]
			if smoke {
				var err error
				if req.RepoPath, err = resolveRepoPath(ctx, client, req.ExperimentName, repoPath, true); err != nil {
					return nil, err
				}
				if req.RepoPath != "" {
					if err := client.RequireCapability(ctx, transport.CapabilityWorktreeRepoPath); err != nil {
						return nil, err
					}
				}
			}
			return client.SubmitRun(ctx, req)
		}),
	}
	flags := cmd.Flags()
	flags.StringVar(&run.NodeName, "node", "", "Worker node name")
	flags.StringSliceVar(&run.GPUIDs, "gpu", nil, "GPU IDs, repeatable")
	flags.IntVar(&run.GPUs, "gpus", 0, "Number of GPUs to reserve")
	flags.Int64Var(&run.GPUMemoryMiB, "gpu-memory-mib", 0, "VRAM to reserve per GPU in MiB (0 = exclusive whole GPU)")
	flags.StringVar((*string)(&run.GPUPacking), "gpu-packing", "", "GPU placement policy when sharing GPUs (auto, spread, pack)")
	flags.StringVar(&run.VenvPath, "venv", "", "Virtual environment path on the Worker")
	flags.StringArrayVar(&env, "env", nil, "Environment variable as KEY=VALUE, repeatable")
	flags.StringArrayVar(&run.ResultFiles, "result-file", nil, "Result file to collect, repeatable")
	flags.StringArrayVar(&artifacts, "artifact", nil, "Artifact as name=path, repeatable")
	flags.Int64Var(&run.StallTimeoutSeconds, "stall-timeout", 0, "Log idle threshold in seconds for stall detection")
	priority, stepName, kind := domain.DefaultRunPriority, "run", "run"
	priorityHelp := "Run scheduling priority"
	if smoke {
		cmd.Use = "smoke <exp> -- <cmd...>"
		cmd.Short = "Submit a smoke run from the experiment worktree"
		run.Scope = domain.RunScopeScratch
		priority, stepName, kind = domain.DefaultSmokePriority, "", ""
		priorityHelp += " (0 uses the smoke default)"
		flags.StringVar(&run.BaseVariantName, "base", "", "Base variant name")
		flags.StringVar(&repoPath, "repo-path", "", "Worktree of the experiment repository to snapshot (default: the worktree containing the current directory)")
	} else {
		cmd.AddCommand(c.ledgerList("list [exp]", "runs", cobra.MaximumNArgs(1), (*transport.HubClient).ListRunsPage))
		flags.StringArrayVar(&matrix, "matrix", nil, "Matrix variable as key=value, repeatable")
	}
	flags.IntVar(&run.Priority, "priority", priority, priorityHelp)
	flags.StringVar(&run.StepName, "step", stepName, "Run step name")
	flags.StringVar(&run.Kind, "kind", kind, "Run kind")
	return cmd
}

func (c *hubCLI) plan() *cobra.Command {
	plan := &cobra.Command{Use: "plan", Short: "Manage matrix and DAG plans"}
	plan.AddCommand(c.ledgerList("list [exp]", "plans", cobra.MaximumNArgs(1), (*transport.HubClient).ListPlans))
	var submitReq transport.SubmitPlanRequest
	submit := &cobra.Command{
		Use:   "submit <plan.yaml|plan.json|->",
		Short: "Submit a plan from a YAML or JSON specification",
		Args:  cobra.ExactArgs(1),
		RunE: c.hubAction(func(cmd *cobra.Command, client *transport.HubClient, args []string) (any, error) {
			spec, err := readPlanSpec(args[0], cmd.InOrStdin())
			if err != nil {
				return nil, err
			}
			req := submitReq
			req.Spec = spec
			if err := transport.RequirePlanCapabilities(cmd.Context(), client, spec); err != nil {
				return nil, err
			}
			if cmd.Name() == "preview" {
				req.DryRun = true
			}
			return client.SubmitPlan(cmd.Context(), req)
		}),
	}
	submit.Flags().BoolVar(&submitReq.Scratch, "scratch", false, "Rehearse the DAG without formal evidence or run reuse")
	submit.Flags().BoolVar(&submitReq.DryRun, "dry-run", false, "Preview expansion and reuse")
	submit.Flags().StringVar(&submitReq.ClientRequestID, "client-request-id", "", "Idempotency ID for this submission")
	preview := &cobra.Command{
		Use:   "preview <plan.yaml|plan.json|->",
		Short: "Preview expansion and reuse without submitting a plan",
		Args:  cobra.ExactArgs(1),
		RunE:  submit.RunE,
	}
	plan.AddCommand(submit, preview, &cobra.Command{
		Use:   "status <plan-id>",
		Short: "Show the plan and its slots",
		Args:  cobra.ExactArgs(1),
		RunE: c.action(func(ctx context.Context, client *transport.HubClient, args []string) (any, error) {
			return client.GetPlan(ctx, args[0])
		}),
	})
	for _, control := range []struct {
		use, short string
		action     transport.ControlAction
	}{
		{"pause <plan-id>", "Pause plan scheduling", transport.ControlActionPause},
		{"resume <plan-id>", "Resume plan scheduling", transport.ControlActionResume},
		{"cancel <plan-id>", "Cancel a plan", transport.ControlActionCancel},
		{"retry <run-id>", "Retry a run", transport.ControlActionRetry},
		{"mark-lost <run-id>", "Mark a run as lost", transport.ControlActionMarkLost},
	} {
		flags := transport.ControlPlanRequest{Action: control.action}
		cmd := &cobra.Command{
			Use:   control.use,
			Short: control.short,
			Args:  cobra.ExactArgs(1),
			RunE: c.action(func(ctx context.Context, client *transport.HubClient, args []string) (any, error) {
				req := flags
				if req.Action == transport.ControlActionRetry || req.Action == transport.ControlActionMarkLost {
					req.RunID = args[0]
				} else {
					req.PlanID = args[0]
				}
				if req.ForceRelease {
					if err := client.RequireCapability(ctx, transport.CapabilityLostForceRelease); err != nil {
						return nil, err
					}
				}
				return client.ControlPlan(ctx, req)
			}),
		}
		switch control.action {
		case transport.ControlActionCancel:
			cmd.Flags().IntVar(&flags.TimeoutSeconds, "timeout", 30, "Seconds to wait before forcing termination")
		case transport.ControlActionRetry:
			cmd.Flags().StringVar(&flags.SlotID, "slot", "", "Plan slot to retry")
		case transport.ControlActionMarkLost:
			cmd.Flags().BoolVar(&flags.ForceRelease, "force-release", false, "Release reservations for an already lost run on a permanently dead host")
			cmd.Flags().StringVar(&flags.Reason, "reason", "", "Reason the run was lost")
		}
		plan.AddCommand(cmd)
	}
	return plan
}

func readPlanSpec(path string, stdin io.Reader) (domain.PlanSpec, error) {
	var spec domain.PlanSpec
	var data []byte
	var err error
	if path == "-" {
		data, err = decodeDocumentJSON(stdin, "plan", path)
	} else {
		data, err = os.ReadFile(path)
		if err == nil && !strings.EqualFold(filepath.Ext(path), ".json") {
			data, err = decodeDocumentJSON(bytes.NewReader(data), "plan", path)
		}
	}
	if err != nil {
		return spec, err
	}
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.UseNumber()
	decoder.DisallowUnknownFields()
	if bytes.Equal(bytes.TrimSpace(data), []byte("null")) {
		return spec, invalidArg("decode plan %q: expected an object", path)
	}
	if err := decoder.Decode(&spec); err != nil {
		return spec, invalidArg("decode plan %q: %w", path, err)
	}
	if err := decoder.Decode(new(json.RawMessage)); err != io.EOF {
		return spec, invalidArg("decode plan %q: expected one JSON value", path)
	}
	return spec, nil
}

func upsertExperiment(ctx context.Context, client *transport.HubClient, exp domain.Experiment) (domain.Experiment, error) {
	paths := []*string{&exp.RepoPath}
	for i := range exp.Config.Datasets {
		paths = append(paths, &exp.Config.Datasets[i].Path)
	}
	for i := range exp.Config.BaseWeights {
		paths = append(paths, &exp.Config.BaseWeights[i].Path)
	}
	for _, path := range paths {
		if *path == "" || filepath.IsAbs(*path) {
			continue
		}
		absolute, err := filepath.Abs(*path)
		if err != nil {
			return domain.Experiment{}, fmt.Errorf("resolve experiment path %q: %w", *path, err)
		}
		*path = absolute
	}
	return client.UpsertExperiment(ctx, transport.UpsertExperimentRequest{Experiment: exp})
}

func readExperiment(path string, stdin io.Reader, name string) (domain.Experiment, error) {
	var experiment domain.Experiment
	if path == "" {
		return experiment, invalidArg("--file requires a path or - for standard input")
	}
	input := stdin
	if path != "-" {
		file, err := os.Open(path)
		if err != nil {
			return experiment, err
		}
		defer file.Close()
		input = file
	}
	data, err := decodeDocumentJSON(input, "experiment", path)
	if err != nil {
		return experiment, err
	}
	var declaration struct {
		Name     string `json:"name"`
		RepoPath string `json:"repo_path"`
		Note     string `json:"note"`
		domain.ExperimentConfig
		FingerprintAlias []string `json:"fingerprint_ignore_args"`
	}
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&declaration); err != nil {
		return experiment, invalidArg("decode experiment %q: %w", path, err)
	}
	if declaration.FingerprintAlias != nil {
		if declaration.FingerprintIgnoreArgs != nil && !slices.Equal(declaration.FingerprintIgnoreArgs, declaration.FingerprintAlias) {
			return experiment, fmt.Errorf("%w: conflicting ignore_args and fingerprint_ignore_args; use one spelling", domain.ErrInvalidArgument)
		}
		declaration.FingerprintIgnoreArgs = declaration.FingerprintAlias
	}
	if declaration.Name != "" && declaration.Name != name {
		return experiment, invalidArg("experiment name %q in %q does not match argument %q", declaration.Name, path, name)
	}
	if strings.TrimSpace(declaration.RepoPath) == "" {
		return experiment, invalidArg("experiment %q requires a non-empty repo_path", path)
	}
	return domain.Experiment{
		Name: name, RepoPath: declaration.RepoPath, Note: declaration.Note, Config: declaration.ExperimentConfig,
	}, nil
}

func decodeDocumentJSON(input io.Reader, kind, path string) ([]byte, error) {
	raw, err := io.ReadAll(input)
	if err != nil {
		return nil, fmt.Errorf("read %s %q: %w", kind, path, err)
	}
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 {
		if path == "-" {
			return nil, invalidArg("decode %s %q: empty input", kind, path)
		}
		return nil, invalidArg("decode %s %q: %w", kind, path, io.EOF)
	}
	// Preserve valid JSON objects on encoding/json so surrogate escapes and number tokens match file JSON.
	if trimmed[0] == '{' && json.Valid(trimmed) {
		return trimmed, nil
	}
	// Decode through JSON to use the domain types' JSON tags for YAML documents.
	decoder := yaml.NewDecoder(bytes.NewReader(raw))
	var doc yaml.Node
	if err := decoder.Decode(&doc); err != nil {
		return nil, invalidArg("decode %s %q: %w", kind, path, err)
	}
	if err := decoder.Decode(new(yaml.Node)); err != io.EOF {
		return nil, invalidArg("decode %s %q: expected one YAML document", kind, path)
	}
	// Bound alias expansion when walking nodes ourselves.
	budget := max(10000, 10*len(raw))
	value, err := yamlJSONValue(doc.Content[0], &budget, make(map[*yaml.Node]bool))
	if err != nil {
		return nil, invalidArg("decode %s %q: %w", kind, path, err)
	}
	if path == "-" && value == nil {
		return nil, invalidArg("decode %s %q: empty document", kind, path)
	}
	data, err := json.Marshal(value)
	if err != nil {
		return nil, invalidArg("convert YAML %s %q to JSON: %w", kind, path, err)
	}
	return data, nil
}

// yamlJSONValue preserves JSON number tokens and date spellings before
// decoding into the domain structs. Let yaml handle duplicate keys and merges.
func yamlJSONValue(node *yaml.Node, budget *int, aliases map[*yaml.Node]bool) (any, error) {
	*budget -= 1 + len(node.Value)
	if *budget < 0 {
		return nil, fmt.Errorf("excessive YAML alias expansion")
	}
	switch node.Kind {
	case yaml.AliasNode:
		if aliases[node.Alias] {
			return nil, fmt.Errorf("recursive YAML alias %q", node.Value)
		}
		aliases[node.Alias] = true
		defer delete(aliases, node.Alias)
		return yamlJSONValue(node.Alias, budget, aliases)
	case yaml.MappingNode:
		var fields map[string]yaml.Node
		if err := node.Decode(&fields); err != nil {
			return nil, err
		}
		out := make(map[string]any, len(fields))
		for key, child := range fields {
			value, err := yamlJSONValue(&child, budget, aliases)
			if err != nil {
				return nil, err
			}
			out[key] = value
		}
		return out, nil
	case yaml.SequenceNode:
		out := make([]any, len(node.Content))
		for i, child := range node.Content {
			value, err := yamlJSONValue(child, budget, aliases)
			if err != nil {
				return nil, err
			}
			out[i] = value
		}
		return out, nil
	}
	switch node.ShortTag() {
	case "!!timestamp":
		return node.Value, nil
	case "!!int", "!!float":
		token := strings.ReplaceAll(strings.TrimPrefix(node.Value, "+"), "_", "")
		if strings.HasPrefix(token, ".") {
			token = "0" + token
		} else if strings.HasPrefix(token, "-.") {
			token = "-0" + token[1:]
		}
		if strings.HasSuffix(token, ".") {
			token += "0"
		}
		if json.Valid([]byte(token)) {
			return json.Number(token), nil
		}
	case "!!str":
		// yaml resolves exponents outside float64 range as plain strings.
		if node.Style == 0 && len(node.Value) > 0 && strings.ContainsRune("-0123456789", rune(node.Value[0])) && json.Valid([]byte(node.Value)) {
			return json.Number(node.Value), nil
		}
	}
	var scalar any
	err := node.Decode(&scalar)
	return scalar, err
}

func (c *hubCLI) waitEvent() *cobra.Command {
	var req transport.WaitEventRequest
	var full bool
	cmd := &cobra.Command{
		Use:   "wait-event",
		Short: "Wait for new Hub events",
		Args:  cobra.NoArgs,
		RunE: c.action(func(ctx context.Context, client *transport.HubClient, _ []string) (any, error) {
			if req.Limit < 0 {
				return nil, fmt.Errorf("%w: --limit must be nonnegative", domain.ErrInvalidArgument)
			}
			req.Payload = "summary"
			if full {
				req.Payload = "full"
			}
			return client.WaitEvent(ctx, req)
		}),
	}
	flags := cmd.Flags()
	flags.BoolVar(&full, "full", false, "Return full conclusion event payloads")
	flags.IntVar(&req.Limit, "limit", 0, "Maximum events (0 for all); continue after last_seq while has_more is true")
	flags.Int64Var(&req.AfterSeq, "after-seq", 0, "Return events after this sequence number")
	flags.StringVar(&req.PlanID, "plan", "", "Filter by plan ID")
	flags.StringVar(&req.RunID, "run", "", "Filter by run ID")
	flags.StringVar(&req.ExperimentID, "exp", "", "Filter by experiment ID or name")
	flags.IntVar(&req.TimeoutSeconds, "timeout", 30, "Seconds to wait for events")
	return cmd
}

func splitVariant(target string) (string, string, error) {
	exp, variant, ok := strings.Cut(target, "/")
	if !ok || exp == "" || variant == "" || strings.Contains(variant, "/") {
		return "", "", invalidArg("expected <exp>/<var>, got %q", target)
	}
	return exp, variant, nil
}

func splitAssignment(flag, entry string) (string, string, error) {
	key, value, ok := strings.Cut(entry, "=")
	if !ok || strings.TrimSpace(key) == "" {
		return "", "", invalidArg("expected --%s key=value, got %q", flag, entry)
	}
	return key, value, nil
}

func (c *hubCLI) action(call func(context.Context, *transport.HubClient, []string) (any, error)) func(*cobra.Command, []string) error {
	return c.hubAction(func(cmd *cobra.Command, client *transport.HubClient, args []string) (any, error) {
		return call(cmd.Context(), client, args)
	})
}

func (c *hubCLI) hubAction(call func(*cobra.Command, *transport.HubClient, []string) (any, error)) func(*cobra.Command, []string) error {
	return func(cmd *cobra.Command, args []string) error {
		if c.home == "" {
			return invalidArg("Hub home is required")
		}
		result, err := call(cmd, transport.NewHubClient(filepath.Join(c.home, "hub.sock")), args)
		if err != nil || result == nil {
			return err
		}
		return c.printResult(cmd.OutOrStdout(), result)
	}
}

// A partial result is the diagnostic. Print it once and let main set the exit code.
func (c *hubCLI) partialFailure(cmd *cobra.Command, result any) (any, error) {
	if err := c.printResult(cmd.OutOrStdout(), result); err != nil {
		return nil, err
	}
	cmd.SilenceErrors = true
	return nil, fmt.Errorf("%s reported failures", cmd.CommandPath())
}
