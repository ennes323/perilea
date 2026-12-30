package hub

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"

	"github.com/ennes323/perilea/internal/domain"
	"github.com/ennes323/perilea/internal/gitstore"
	"github.com/ennes323/perilea/internal/transport"
)

func (h *Hub) OpenWorkspace(ctx context.Context, req transport.OpenWorkspaceRequest) (transport.OpenWorkspaceResponse, error) {
	var response transport.OpenWorkspaceResponse
	if req.ExperimentName == "" || req.VariantName == "" {
		return response, fmt.Errorf("%w: experiment and variant names are required", domain.ErrInvalidArgument)
	}
	if req.Revision < 0 || (req.SourceRef != "" && req.Revision != 0) {
		return response, fmt.Errorf("%w: specify either a ref or a positive revision", domain.ErrInvalidArgument)
	}
	h.lifecycleMu.RLock()
	defer h.lifecycleMu.RUnlock()
	exp, err := h.workspaceExperiment(ctx, req.ExperimentName)
	if err == nil {
		err = refuseArchived("experiment", exp.DisplayName(), exp.ArchivedAt)
	}
	if err != nil {
		return response, err
	}
	// A workspace may be open under a name that no variant has yet.
	variant, err := h.writableVariant(ctx, exp, req.VariantName)
	if err != nil && !errors.Is(err, domain.ErrNotFound) {
		return response, err
	}
	var commit string
	if req.SourceRef != "" {
		commit, err = h.git.ResolveCommit(ctx, exp.RepoPath, req.SourceRef)
		if err != nil {
			return response, err
		}
	} else {
		if err == nil {
			rev, lookupErr := h.store.GetVariantRevision(ctx, variant.ID, req.Revision)
			commit, err = rev.SnapshotCommit, lookupErr
		}
		// Only an implicit start may fall back to the frontier HEAD.
		if err != nil && (req.Revision != 0 || !errors.Is(err, domain.ErrNotFound)) {
			return response, err
		}
	}
	rec, err := h.git.OpenWorktree(ctx, gitstore.WorktreeOpenOptions{
		RepoPath: exp.RepoPath, ExperimentName: exp.DisplayName(), VariantName: req.VariantName,
		CommitOID: commit, Dir: req.Dir,
	})
	if err != nil {
		return response, err
	}
	response.Workspace = transport.Workspace(rec)
	return response, nil
}

func (h *Hub) ListWorkspaces(ctx context.Context, experimentName string) (transport.ListWorkspacesResponse, error) {
	var response transport.ListWorkspacesResponse
	if experimentName == "" {
		return response, fmt.Errorf("%w: experiment name is required", domain.ErrInvalidArgument)
	}
	exp, err := h.GetExperiment(ctx, experimentName)
	if err != nil {
		return response, err
	}
	records, err := h.git.ListWorktrees(ctx, exp.RepoPath)
	if err != nil {
		return response, err
	}
	response.ExperimentName = exp.DisplayName()
	response.Workspaces = []transport.Workspace{}
	for _, rec := range records {
		if rec.ExperimentName == exp.DisplayName() {
			response.Workspaces = append(response.Workspaces, transport.Workspace(rec))
		}
	}
	return response, nil
}

func (h *Hub) CloseWorkspace(ctx context.Context, req transport.CloseWorkspaceRequest) (transport.CloseWorkspaceResponse, error) {
	var response transport.CloseWorkspaceResponse
	if req.ExperimentName == "" || req.VariantName == "" {
		return response, fmt.Errorf("%w: experiment and variant names are required", domain.ErrInvalidArgument)
	}
	h.lifecycleMu.RLock()
	defer h.lifecycleMu.RUnlock()
	exp, err := h.workspaceExperiment(ctx, req.ExperimentName)
	if err != nil {
		return response, err
	}
	if _, err := h.currentVariant(ctx, exp, req.VariantName); err != nil && !errors.Is(err, domain.ErrNotFound) {
		return response, err
	}
	// Git first resolves and verifies the worktree and excludes snapshots.
	// Fence new publications only from the live ledger check through removal.
	// lifecycleMu still prevents rename, deletion and repository replacement.
	locked := false
	defer func() {
		if locked {
			h.workspaceGate.Unlock()
		}
	}()
	rec, err := h.git.CloseWorktree(ctx, gitstore.WorktreeCloseOptions{
		RepoPath: exp.RepoPath, ExperimentName: exp.DisplayName(), VariantName: req.VariantName,
		DiscardDirty: req.DiscardDirty, DiscardIgnored: req.DiscardIgnored,
		CheckSafe: func(root string) error {
			h.workspaceGate.Lock()
			locked = true
			current, err := h.workspaceExperiment(ctx, req.ExperimentName)
			if err != nil {
				return err
			}
			if current.ID != exp.ID || current.RepoPath != exp.RepoPath || current.DisplayName() != exp.DisplayName() {
				return fmt.Errorf("%w: workspace experiment changed during close", domain.ErrConflict)
			}
			if _, err := h.currentVariant(ctx, current, req.VariantName); err != nil && !errors.Is(err, domain.ErrNotFound) {
				return err
			}
			return h.checkWorkspaceRuns(ctx, root)
		},
	})
	if err != nil {
		return response, err
	}
	return transport.CloseWorkspaceResponse{Workspace: transport.Workspace(rec), Closed: true}, nil
}

// workspaceExperiment accepts an experiment ID or its current name.
func (h *Hub) workspaceExperiment(ctx context.Context, nameOrID string) (domain.Experiment, error) {
	exp, err := h.GetExperiment(ctx, nameOrID)
	if err == nil && nameOrID != exp.ID {
		err = refuseOldName("experiment", nameOrID, exp.DisplayName())
	}
	return exp, err
}

// Git holds the workspace lock here. Read run inputs without scheduling or re-entering Git.
func (h *Hub) checkWorkspaceRuns(ctx context.Context, root string) error {
	runs, err := h.store.ListRunsByStatus(ctx, domain.RunStatusQueued, domain.RunStatusAssigned,
		domain.RunStatusPreparing, domain.RunStatusRunning)
	if err != nil {
		return err
	}
	root = workspaceCanonicalPath(root)
	configs := make(map[string]domain.ExperimentConfig)
	plans := make(planSpecs)
	for _, run := range runs {
		cfg, ok := configs[run.ExperimentID]
		if !ok {
			exp, err := h.store.GetExperimentByID(ctx, run.ExperimentID)
			if err != nil {
				return err
			}
			cfg = exp.Config
			configs[run.ExperimentID] = cfg
		}
		paths := workspaceConfigPaths(cfg)
		// The run row stores an environment hash, not the submitted venv path.
		if run.CreatedByPlanID == "" {
			meta, known, err := h.loadRunMetadata(run.ID)
			if err != nil {
				return err
			}
			if !known {
				return fmt.Errorf("%w: active run %s metadata unavailable; refusing to close workspace %q", domain.ErrPrecondition, run.ID, root)
			}
			paths = append(paths, meta.Spec.VenvPath)
			paths = slices.AppendSeq(paths, maps.Values(meta.Spec.DataDirs))
			paths = append(paths, workspaceConfigPaths(domain.ExperimentConfig{
				EnvSpec: meta.EnvSpec, Env: meta.Spec.Env, Datasets: meta.Datasets,
			})...)
		} else {
			saved, ok := plans[run.CreatedByPlanID]
			if !ok {
				plan, err := h.store.GetPlanByID(ctx, run.CreatedByPlanID)
				if err != nil {
					return err
				}
				saved, err = plans.get(plan)
				if err != nil {
					return err
				}
			}
			step, err := h.effectiveRunStep(ctx, saved, run)
			if err != nil {
				return err
			}
			paths = appendPlanPaths(paths, saved, step)
		}
		if err := checkWorkspacePaths(root, "active run "+run.ID, run, paths); err != nil {
			return err
		}
	}
	// A pending slot has no run yet. An active slot can still need its
	// inputs after the run fails, until advancement resolves the retry.
	// Resolve both from the saved plan without publishing a run or reading Git.
	exps, err := h.store.ListExperiments(ctx, true)
	if err != nil {
		return err
	}
	for _, exp := range exps {
		open, err := h.store.ListPlans(ctx, exp.ID, domain.PlanStatusActive, domain.PlanStatusPaused)
		if err != nil {
			return err
		}
		for _, plan := range open {
			slots, err := h.store.ListPlanSlots(ctx, plan.ID)
			if err != nil {
				return err
			}
			for _, slot := range slots {
				if slot.Status != domain.PlanSlotStatusPending && slot.Status != domain.PlanSlotStatusActive {
					continue
				}
				saved, err := plans.get(plan)
				if err != nil {
					return err
				}
				step, err := domain.EffectiveStep(saved, slot)
				if err != nil {
					return err
				}
				run, err := newPlanRun(plan, saved, slot, step, nil)
				if err != nil {
					return err
				}
				paths := appendPlanPaths(workspaceConfigPaths(exp.Config), saved, step)
				if err := checkWorkspacePaths(root, string(slot.Status)+" slot "+slot.ID, run, paths); err != nil {
					return err
				}
			}
		}
	}
	return nil
}

func appendPlanPaths(paths []string, saved domain.SavedPlanSpec, step domain.PlanStepSpec) []string {
	paths = append(paths, workspaceConfigPaths(saved.Config)...)
	paths = append(paths, step.VenvPath)
	for _, value := range step.Env {
		paths = appendWorkspacePaths(paths, value)
	}
	paths = slices.AppendSeq(paths, maps.Values(saved.Inputs.DataDirs))
	return paths
}

// Like command execution, expand matrix values once and leave environment
// references and unknown keys intact. Never interpret a replacement as a template.
var workspacePlaceholder = regexp.MustCompile(`\$\{[^{}]*\}|\{[^{}]+\}`)

func checkWorkspacePaths(root, owner string, run domain.Run, paths []string) error {
	for _, raw := range run.Command {
		arg := workspacePlaceholder.ReplaceAllStringFunc(raw, func(token string) string {
			if token[0] == '$' {
				return token
			}
			if value, ok := run.MatrixVars[token[1:len(token)-1]]; ok {
				return fmt.Sprint(value)
			}
			return token
		})
		paths = appendWorkspacePaths(paths, arg)
		if _, value, ok := strings.Cut(arg, "="); ok && value != "" {
			paths = appendWorkspacePaths(paths, value)
		}
		if len(arg) > 2 && arg[0] == '-' && arg[1] != '-' && strings.ContainsRune(arg[2:], filepath.Separator) {
			paths = appendWorkspacePaths(paths, arg[2:])
		}
	}
	var actual map[string]any
	if len(run.ActualEnv) != 0 {
		if err := json.Unmarshal(run.ActualEnv, &actual); err != nil {
			return fmt.Errorf("decode environment for run %s: %w", run.ID, err)
		}
	}
	for _, values := range []map[string]any{actual, run.MatrixVars} {
		for _, value := range values {
			if path, ok := value.(string); ok {
				paths = appendWorkspacePaths(paths, path)
			}
		}
	}
	for _, path := range paths {
		// Relative command, environment, interpreter and venv values belong to
		// the Worker. The Hub process working directory is unrelated to them.
		if !filepath.IsAbs(path) {
			continue
		}
		touches, err := pathTouchesWorkspace(path, root)
		if err != nil {
			return err
		}
		if touches {
			return fmt.Errorf("%w: %s uses path %q inside workspace %q", domain.ErrPrecondition, owner, path, root)
		}
	}
	return nil
}

func workspaceConfigPaths(cfg domain.ExperimentConfig) []string {
	var paths []string
	for _, value := range cfg.Env {
		paths = appendWorkspacePaths(paths, value)
	}
	if cfg.EnvSpec != nil {
		// ProjectPath is relative to an immutable code tree.
		paths = append(paths, cfg.EnvSpec.Python)
	}
	for _, dataset := range cfg.Datasets {
		manifest := dataset.ManifestPath
		if manifest != "" && !filepath.IsAbs(manifest) {
			// Preserve symlinks before ".." for pathTouchesWorkspace.
			manifest = dataset.Path + string(filepath.Separator) + manifest
		}
		paths = append(paths, dataset.Path, manifest)
	}
	for _, weight := range cfg.BaseWeights {
		paths = append(paths, weight.Path)
	}
	return paths
}

func workspaceCanonicalPath(path string) string {
	if resolved, err := filepath.EvalSymlinks(path); err == nil {
		return resolved
	}
	return filepath.Clean(path)
}

func appendWorkspacePaths(paths []string, value string) []string {
	paths = append(paths, value)
	if strings.ContainsRune(value, filepath.ListSeparator) {
		paths = append(paths, filepath.SplitList(value)...)
	}
	return paths
}

// Resolve each link before processing "..". A link inside the workspace
// remains a dependency even if its target lies outside the workspace.
func pathTouchesWorkspace(rawPath, canonicalRoot string) (bool, error) {
	const sep = string(filepath.Separator)
	rootInfo, rootErr := os.Lstat(canonicalRoot)
	if rootErr != nil {
		rootInfo = nil
	}
	cur := sep
	remaining := rawPath
	hops := 0
	for {
		if cur == canonicalRoot {
			return true, nil
		}
		if remaining == "" {
			return false, nil
		}
		part, rest, _ := strings.Cut(remaining, sep)
		remaining = rest
		if part == "" || part == "." {
			continue
		}
		if part == ".." {
			cur = filepath.Dir(cur)
			continue
		}
		next := filepath.Join(cur, part)
		if next == canonicalRoot {
			return true, nil
		}
		info, err := os.Lstat(next)
		if errors.Is(err, os.ErrNotExist) {
			// The existing prefix is canonical even for a future output path.
			p := filepath.Join(next, remaining)
			return p == canonicalRoot || strings.HasPrefix(p, canonicalRoot+sep), nil
		}
		if err != nil {
			return false, err
		}
		if rootInfo != nil && os.SameFile(info, rootInfo) {
			return true, nil
		}
		if info.Mode()&os.ModeSymlink == 0 {
			cur = next
			continue
		}
		hops++
		if hops > 40 {
			return false, fmt.Errorf("%w: too many symlinks resolving %q", domain.ErrPrecondition, rawPath)
		}
		target, err := os.Readlink(next)
		if err != nil {
			return false, err
		}
		if filepath.IsAbs(target) {
			cur = sep
		}
		remaining = target + sep + remaining
	}
}
