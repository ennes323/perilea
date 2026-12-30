package hub

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/ennes323/perilea/internal/domain"
	"github.com/ennes323/perilea/internal/scheduler"
	"github.com/ennes323/perilea/internal/store"
	"github.com/ennes323/perilea/internal/transport"
)

// Release after publication, before scheduling or worker RPCs. The deferred
// call also covers validation and ledger errors before publication.
func (h *Hub) beginRunAdmission() func() {
	h.workspaceGate.RLock()
	return sync.OnceFunc(h.workspaceGate.RUnlock)
}

// A cancelling run still occupies the unique active key. Wait outside all
// admission locks and resolve the request again before creating a plan.
type matrixCancelWait struct{ done <-chan struct{} }

func (*matrixCancelWait) Error() string { return "waiting for matrix run cancellation" }

func (h *Hub) SubmitRun(ctx context.Context, req transport.SubmitRunRequest) (domain.Run, error) {
	for {
		if err := h.daemonCtx.Err(); err != nil {
			return domain.Run{}, err
		}
		run, err := h.trySubmitRun(ctx, req)
		wait, ok := err.(*matrixCancelWait)
		if !ok {
			if err == nil && run.Status == domain.RunStatusQueued {
				run.Warnings = append(run.Warnings, h.capacityWarnings(ctx, []domain.Run{run})...)
			}
			return run, err
		}
		select {
		case <-wait.done:
		case <-ctx.Done():
			return domain.Run{}, ctx.Err()
		case <-h.daemonCtx.Done():
			return domain.Run{}, h.daemonCtx.Err()
		}
	}
}

func (h *Hub) trySubmitRun(ctx context.Context, req transport.SubmitRunRequest) (result domain.Run, err error) {
	if req.ExperimentName == "" || len(req.Command) == 0 || req.Command[0] == "" {
		return domain.Run{}, fmt.Errorf("%w: experiment name and command are required", domain.ErrInvalidArgument)
	}
	if req.Scope == "" {
		req.Scope = domain.RunScopeScratch
		if req.VariantName != "" {
			req.Scope = domain.RunScopeMatrix
		}
	}
	if req.RepoPath != "" && req.Scope != domain.RunScopeScratch {
		return domain.Run{}, fmt.Errorf("%w: repo_path is only valid for smoke runs", domain.ErrInvalidArgument)
	}
	if req.Scope != domain.RunScopeMatrix && req.Scope != domain.RunScopeScratch {
		return domain.Run{}, fmt.Errorf("%w: unsupported run scope %q", domain.ErrInvalidArgument, req.Scope)
	}
	if req.GPUs < 0 {
		return domain.Run{}, fmt.Errorf("%w: GPU count must be nonnegative", domain.ErrInvalidArgument)
	}
	if req.GPUMemoryMiB < 0 {
		return domain.Run{}, fmt.Errorf("%w: gpu_memory_mib must be nonnegative", domain.ErrInvalidArgument)
	}
	if req.GPUMemoryMiB > 0 && req.GPUs == 0 && len(req.GPUIDs) == 0 {
		return domain.Run{}, fmt.Errorf("%w: gpu_memory_mib requires at least one GPU", domain.ErrInvalidArgument)
	}
	if req.GPUPacking != "" && !req.GPUPacking.Valid() {
		return domain.Run{}, fmt.Errorf("%w: invalid gpu_packing %q", domain.ErrInvalidArgument, req.GPUPacking)
	}
	if req.Scope == domain.RunScopeScratch && req.Priority == 0 {
		req.Priority = domain.DefaultSmokePriority
	}
	if req.StepName == "" {
		req.StepName = "run"
	}
	if req.Kind == "" {
		req.Kind = "run"
	}
	h.lifecycleMu.RLock()
	ledgerWritten := sync.OnceFunc(h.lifecycleMu.RUnlock)
	defer ledgerWritten()
	exp, err := h.writableExperiment(ctx, req.ExperimentName)
	if err != nil {
		return domain.Run{}, err
	}
	sourceRepoPath, expectedCommonDir, err := snapshotRepoPath(ctx, exp.RepoPath, req.RepoPath)
	if err != nil {
		return domain.Run{}, err
	}
	resultFiles := req.ResultFiles
	if len(resultFiles) == 0 {
		resultFiles = exp.Config.ResultFiles
	}
	for _, rel := range resultFiles {
		if err := validateOutputPath(rel); err != nil {
			return domain.Run{}, err
		}
	}
	artifactNames := make(map[string]bool, len(req.Artifacts))
	for _, art := range req.Artifacts {
		if err := domain.ValidateArtifactName(art.Name); err != nil {
			return domain.Run{}, err
		}
		if artifactNames[art.Name] {
			return domain.Run{}, fmt.Errorf("%w: duplicate artifact name %q", domain.ErrInvalidArgument, art.Name)
		}
		artifactNames[art.Name] = true
		if err := validateOutputPath(art.Path); err != nil {
			return domain.Run{}, err
		}
	}
	if err := validateEnvMap(exp.Config.Env); err != nil {
		return domain.Run{}, err
	}
	if err := validateEnvMap(req.Env); err != nil {
		return domain.Run{}, err
	}
	queued := req.GPUs > 0 && len(req.GPUIDs) == 0
	var node domain.Node
	automaticCPU := !queued && req.NodeName == "" && len(req.GPUIDs) == 0
	if req.NodeName != "" || len(req.GPUIDs) > 0 {
		node, err = h.targetNode(ctx, req.NodeName)
		if err != nil {
			return domain.Run{}, err
		}
		if !queued && node.Status == domain.NodeStatusDraining {
			return domain.Run{}, fmt.Errorf("%w: node %s is draining", domain.ErrConflict, node.Name)
		}
	}

	run := domain.Run{
		ID: domain.NewULID(), ExperimentID: exp.ID, Scope: req.Scope, Priority: req.Priority,
		StepName: req.StepName, Kind: req.Kind, Command: req.Command, MatrixVars: req.MatrixVars,
		GPUMemoryMiB: req.GPUMemoryMiB,
	}
	var variant domain.Variant
	var smokeRef string
	var smokeCommitted bool
	defer func() {
		if smokeRef != "" && !smokeCommitted {
			_ = h.git.DeleteRef(context.WithoutCancel(ctx), smokeRef)
		}
	}()
	variantName, variantKey := "scratch", "scratch"
	if req.Scope == domain.RunScopeMatrix {
		variant, err = h.writableVariant(ctx, exp, req.VariantName)
		if err != nil {
			return domain.Run{}, err
		}
		run.VariantID, run.VariantRevision = variant.ID, &variant.Revision
		run.SnapshotCommit, run.CodeTreeHash = variant.SnapshotCommit, variant.CodeTreeHash
		variantName, variantKey = variant.Name, variant.ID
	} else {
		base := req.BaseVariantName
		if base == "" {
			base = req.VariantName
		}
		if base != "" {
			baseVariant, err := h.writableVariant(ctx, exp, base)
			if err != nil {
				return domain.Run{}, err
			}
			run.BaseVariantID = baseVariant.ID
		}
		snapshot, err := h.git.SnapshotWorktree(ctx, domain.SnapshotOptions{
			RepoPath: sourceRepoPath, ExpectedCommonDir: expectedCommonDir, GitRef: domain.SmokeGitRef(run.ID),
		})
		if err != nil {
			return domain.Run{}, err
		}
		smokeRef = snapshot.GitRef
		run.SnapshotCommit, run.CodeTreeHash = snapshot.SnapshotCommit, snapshot.CodeTreeHash
		run.Warnings = snapshot.Warnings
		// Queueing and dispatch can both reload the run without its transient provenance.
		defer func() {
			if result.ID != "" {
				result.SourceWorktree = snapshot.SourceWorktree
				result.SourceCommit = snapshot.SourceCommit
				dirty := snapshot.Dirty
				result.Dirty = &dirty
			}
		}()
	}

	inputs, releaseWeights, err := h.resolveRunInputs(ctx, exp.Config, false)
	if err != nil {
		return domain.Run{}, err
	}
	defer releaseWeights()
	env := mergeEnv(exp.Config.Env, req.Env)
	if err := prepareRunIdentity(&run, variantKey, exp.Config, inputs, req.VenvPath, env, nil); err != nil {
		return domain.Run{}, err
	}
	meta := runMetadata{
		GPUsRequired: max(req.GPUs, len(req.GPUIDs)),
		GPUMemoryMiB: req.GPUMemoryMiB, GPUPacking: req.GPUPacking,
		EnvSpec: exp.Config.EnvSpec, Datasets: exp.Config.Datasets,
		Spec: transport.RunSpec{
			Env: env, VenvPath: req.VenvPath, DataDirs: inputs.DataDirs, ResultFiles: slices.Clone(resultFiles),
			Artifacts: slices.Clone(req.Artifacts), StallTimeoutSeconds: req.StallTimeoutSeconds,
		},
	}
	if req.NodeName != "" {
		meta.AllowedNodes = []string{node.ID}
	}

	var worker *workerConnection
	var sources map[scheduler.AssetKey]assetSource
	var missing []scheduler.AssetKey
	if !queued {
		// Preserve formal run reuse even if the requested node no longer holds its inputs.
		if req.Scope == domain.RunScopeMatrix {
			h.reconcileMu.Lock()
			published := h.beginRunAdmission()
			_, found, err := h.findReusableMatrixRun(ctx, run.IdempotencyKey, meta.GPUsRequired, req)
			if err != nil || found {
				defer h.reconcileMu.Unlock()
				defer published()
				if err != nil {
					return domain.Run{}, err
				}
				return h.submitMatrixRunLocked(ctx, exp, variant, node, req, run, meta, inputs, nil, nil, false, nil,
					func() { published(); ledgerWritten() })
			}
			// Drop both admission locks for asset resolution, preparation and uploads.
			// After reacquiring both: on the direct (!queued) path, resolve the explicit
			// node again and reject draining, retired or changed endpoints; on the queued
			// path (missing assets), the explicit node recheck is skipped. Matrix runs
			// always repeat the reuse lookup, and repeat placement checks only when a
			// nonterminal candidate is reused or when !queued && !found.
			published()
			h.reconcileMu.Unlock()
		}
		sources, err = h.runAssetSources(ctx, run, meta, nil, passExperiments{exp.ID: exp})
		if err != nil {
			return domain.Run{}, err
		}
		if automaticCPU {
			nodes, snapshots, err := h.placementSnapshots(ctx, nil, sources, nil)
			if err != nil {
				return domain.Run{}, err
			}
			assignments := scheduler.Assign([]scheduler.QueuedRun{{Run: run, RequiredAssets: orderedAssetKeys(sources)}}, snapshots, scheduler.AssignOptions{})
			if len(assignments) == 0 {
				// Let the normal scheduler choose where to prepare missing assets.
				queued = true
			} else {
				node = nodes[assignments[0].NodeID]
			}
		}
	}
	if !queued {
		var cache transport.WorkerCacheSummary
		if len(node.Cache) > 0 {
			if err := json.Unmarshal(node.Cache, &cache); err != nil {
				return domain.Run{}, fmt.Errorf("node %s probe cache: %w", node.Name, err)
			}
		}
		ready := h.readyCacheAssets(node, indexWorkerCache(cache), sources)
		for _, key := range orderedAssetKeys(sources) {
			if !ready[key] {
				missing = append(missing, key)
			}
		}
		if len(missing) > 0 {
			if len(req.GPUIDs) > 0 {
				names := make([]string, 0, len(missing))
				for _, key := range missing {
					h.prep.Start(node, key, sources[key])
					names = append(names, string(key.Kind)+":"+key.ID)
				}
				return domain.Run{}, fmt.Errorf("%w: node %s needs %s", domain.ErrPrecondition, node.Name, strings.Join(names, ", "))
			}
			queued = true
			if req.NodeName != "" {
				meta.AllowedNodes = []string{node.Name}
			}
		} else {
			worker, err = h.workerFor(ctx, node)
			if err != nil {
				return domain.Run{}, err
			}
			// An upload failure must leave no run or plan rows behind.
			if node.Mode == domain.NodeModeLocal {
				if err := h.prepareLocalRunAssets(ctx, worker, node, run.CodeTreeHash, baseWeightRefs(run), true); err != nil {
					return domain.Run{}, err
				}
				for _, ds := range meta.Datasets {
					key := datasetAssetKey(ds.Name, inputs.DatasetManifests[ds.Name])
					if _, err := h.prepareAsset(ctx, node, key, assetSource{dataset: ds}, nil); err != nil {
						if ctx.Err() != nil {
							return domain.Run{}, ctx.Err()
						}
						return domain.Run{}, fmt.Errorf("%w: dataset %q: %v", domain.ErrPrecondition, ds.Name, err)
					}
				}
			}
		}
	}

	h.reconcileMu.Lock()
	defer h.reconcileMu.Unlock()
	published := h.beginRunAdmission()
	defer published()
	if !queued {
		current, err := h.targetNode(ctx, node.Name)
		if err != nil {
			return domain.Run{}, err
		}
		if (automaticCPU && current.Status != domain.NodeStatusOnline) || current.Status == domain.NodeStatusDraining || current.Status == domain.NodeStatusRetired || !sameWorkerEndpoint(current, node) {
			return domain.Run{}, fmt.Errorf("%w: target node %s changed during submit", domain.ErrConflict, node.Name)
		}
		if automaticCPU {
			eligible, err := livePlacement(current, node, meta, false)
			if err != nil {
				return domain.Run{}, err
			}
			queued = !eligible || worker != h.registry.current(current.ID) || node.InstanceID != current.InstanceID
		}
		node = current
	}
	startPrepare := func() {
		for _, key := range missing {
			h.prep.Start(node, key, sources[key])
		}
		h.kick(node.ID)
	}
	if req.Scope == domain.RunScopeMatrix {
		bound, err := h.submitMatrixRunLocked(ctx, exp, variant, node, req, run, meta, inputs, worker, sources, queued, missing,
			func() { published(); ledgerWritten() })
		if bound.ID != "" && len(missing) > 0 {
			startPrepare()
		}
		return bound, err
	}
	var gpuIDs []string
	if !queued {
		gpuIDs, err = h.resolveExplicitGPUIDs(ctx, node, req.GPUIDs, req.GPUMemoryMiB, false)
		if err != nil {
			return domain.Run{}, err
		}
	}
	run, err = h.createSmokeRun(ctx, run, meta)
	published()
	ledgerWritten()
	if err != nil {
		return run, err
	}
	smokeCommitted = true
	if len(missing) > 0 {
		startPrepare()
		return run, nil
	}
	if queued {
		scheduleErr := h.scheduleRequestLocked(ctx)
		if h.daemonCtx.Err() != nil {
			return run, errors.Join(scheduleErr, h.daemonCtx.Err())
		}
		current, err := h.store.GetRunByID(context.WithoutCancel(ctx), run.ID)
		scheduleErr = submissionErrors(scheduleErr, "", []domain.Run{run}, &current.Warnings)
		return current, errors.Join(scheduleErr, err)
	}
	assigned, err := h.assignRunLocked(ctx, run.ID, node, gpuIDs, req.GPUMemoryMiB)
	if err != nil {
		return run, err
	}
	spec, err := makeRunSpec(assigned, exp.Name, variantName, node, meta, sources)
	if err != nil {
		return assigned, err
	}
	return h.dispatchRunLocked(ctx, worker, node, assigned, spec, false)
}

func (h *Hub) createSmokeRun(ctx context.Context, run domain.Run, meta runMetadata) (domain.Run, error) {
	if err := h.saveRunMetadata(run.ID, meta); err != nil {
		return domain.Run{}, err
	}
	saved, err := h.store.CreateRun(ctx, run)
	if err != nil {
		return saved, errors.Join(err, h.removeRunMetadata(run.ID))
	}
	return saved, nil
}

func buildSingleRunPlan(exp domain.Experiment, variant domain.Variant, req transport.SubmitRunRequest, inputs domain.RunInputs, allowedNodes []string) (domain.Plan, []domain.PlanSlot, error) {
	stepArtifacts := planArtifacts(req.Artifacts)
	var matrix map[string][]any
	if len(req.MatrixVars) > 0 {
		matrix = make(map[string][]any, len(req.MatrixVars))
		for k, v := range req.MatrixVars {
			matrix[k] = []any{v}
		}
	}
	planSpec := domain.PlanSpec{
		Experiment: exp.Name,
		Name:       fmt.Sprintf("run:%s/%s", variant.Name, req.StepName),
		Variants:   []string{variant.Name},
		Matrix:     matrix,
		Steps: []domain.PlanStepSpec{{
			Name:                req.StepName,
			Kind:                req.Kind,
			Scope:               domain.PlanSlotScopeMatrix,
			GPUs:                max(req.GPUs, len(req.GPUIDs)),
			GPUMemoryMiB:        req.GPUMemoryMiB,
			Command:             slices.Clone(req.Command),
			Env:                 maps.Clone(req.Env),
			VenvPath:            req.VenvPath,
			StallTimeoutSeconds: req.StallTimeoutSeconds,
			ResultFiles:         slices.Clone(req.ResultFiles),
			Artifacts:           stepArtifacts,
		}},
		Scheduling: domain.PlanSchedulingSpec{Nodes: allowedNodes, GPUPacking: req.GPUPacking},
	}
	plan := domain.Plan{
		ID: domain.NewULID(), ExperimentID: exp.ID, Name: planSpec.Name, Status: domain.PlanStatusActive,
	}
	expanded, err := scheduler.Expand(plan.ID, planSpec, map[string]string{variant.Name: variant.ID})
	if err != nil {
		return domain.Plan{}, nil, err
	}
	variant.CurrentName = "" // A stored spec holds initial names only.
	saved := domain.SavedPlanSpec{
		PlanSpec: planSpec, Config: exp.Config, Inputs: inputs,
		Variants: map[string]domain.Variant{variant.ID: variant},
	}
	plan.Spec, err = json.Marshal(saved)
	if err != nil {
		return domain.Plan{}, nil, err
	}
	slots := make([]domain.PlanSlot, 0, len(expanded.Slots))
	for _, entry := range expanded.Slots {
		slots = append(slots, entry.Slot)
	}
	return plan, slots, nil
}

func (h *Hub) findReusableMatrixRun(ctx context.Context, key string, gpusRequired int, req transport.SubmitRunRequest) (domain.Run, bool, error) {
	candidates, err := h.store.ListReusableRunsByIdempotencyKey(ctx, key)
	if err != nil || len(candidates) == 0 {
		return domain.Run{}, false, err
	}
	var pending error
	artifacts := planArtifacts(req.Artifacts)
	for _, candidate := range candidates {
		if op := h.inflightDispatch[candidate.ID]; !candidate.Status.IsTerminal() && op != nil && op.cancel != nil {
			pending = &matrixCancelWait{done: op.done}
			continue
		}
		if !candidate.Status.IsTerminal() || len(candidate.GPUIDs) == gpusRequired {
			ok, err := h.compatibleOutputs(ctx, candidate, artifacts, req.ResultFiles)
			if err != nil || ok {
				return candidate, ok, err
			}
		}
	}
	return domain.Run{}, false, pending
}

// submitMatrixRunLocked requires h.reconcileMu.Lock.
// May temporarily release and reacquire h.reconcileMu during I/O via callees.
func (h *Hub) submitMatrixRunLocked(ctx context.Context, exp domain.Experiment, variant domain.Variant, node domain.Node, req transport.SubmitRunRequest, run domain.Run, meta runMetadata, inputs domain.RunInputs, worker *workerConnection, sources map[scheduler.AssetKey]assetSource, queued bool, missing []scheduler.AssetKey, published func()) (domain.Run, error) {
	plan, slots, err := buildSingleRunPlan(exp, variant, req, inputs, meta.AllowedNodes)
	if err != nil {
		return domain.Run{}, err
	}

	run.CreatedByPlanID = plan.ID
	run.Status = domain.RunStatusQueued
	var gpuIDs []string
	candidate, found, err := h.findReusableMatrixRun(ctx, run.IdempotencyKey, meta.GPUsRequired, req)
	if err != nil {
		return domain.Run{}, err
	}
	if found && !candidate.Status.IsTerminal() {
		step := domain.PlanStepSpec{Name: req.StepName, GPUs: meta.GPUsRequired, GPUMemoryMiB: meta.GPUMemoryMiB, Nodes: meta.AllowedNodes}
		if err := h.checkActivePlacement(ctx, domain.SavedPlanSpec{}, step, candidate); err != nil {
			return domain.Run{}, err
		}
		if len(req.GPUIDs) > 0 {
			ids, err := h.resolveExplicitGPUIDs(ctx, node, req.GPUIDs, req.GPUMemoryMiB, true)
			if err != nil {
				return domain.Run{}, err
			}
			if node.ID != candidate.NodeID || !slices.Equal(ids, candidate.GPUIDs) {
				return domain.Run{}, fmt.Errorf("%w: active run %s uses a different GPU assignment", domain.ErrConflict, candidate.ID)
			}
		}
	}
	if !queued && !found {
		gpuIDs, err = h.resolveExplicitGPUIDs(ctx, node, req.GPUIDs, req.GPUMemoryMiB, false)
		if err != nil {
			return domain.Run{}, err
		}
	}

	savedPlan, savedSlots, _, err := h.store.CreatePlanWithSlots(ctx, plan, slots, nil)
	if err != nil {
		return domain.Run{}, err
	}
	bound, reused, err := h.store.BindSlotRun(ctx, store.BindSlotRunParams{
		SlotID: savedSlots[0].ID, ReuseCompleted: found, ReuseRunID: candidate.ID, Run: run,
	})
	if err != nil {
		return domain.Run{}, err
	}
	published()
	eventErr := h.planEvent(context.WithoutCancel(ctx), "plan_submitted", savedPlan)
	if len(missing) > 0 {
		return bound, eventErr
	}
	if queued || reused {
		var advanceErr error
		if queued {
			advanceErr = h.scheduleRequestLocked(ctx)
		} else {
			advanceErr = h.advancePlansLocked(ctx)
		}
		if h.daemonCtx.Err() != nil {
			return bound, errors.Join(eventErr, advanceErr, h.daemonCtx.Err())
		}
		current, err := h.store.GetRunByID(context.WithoutCancel(ctx), bound.ID)
		advanceErr = submissionErrors(advanceErr, savedPlan.ID, []domain.Run{bound}, &current.Warnings)
		return current, errors.Join(eventErr, advanceErr, err)
	}
	assigned, err := h.assignRunLocked(ctx, bound.ID, node, gpuIDs, req.GPUMemoryMiB)
	if err != nil {
		return bound, errors.Join(eventErr, err)
	}
	spec, err := makeRunSpec(assigned, exp.Name, variant.Name, node, meta, sources)
	if err != nil {
		return assigned, errors.Join(eventErr, err)
	}
	current, dispatchErr := h.dispatchRunLocked(ctx, worker, node, assigned, spec, false)
	advErr := h.advancePlansLocked(context.WithoutCancel(ctx))
	advErr = submissionErrors(advErr, savedPlan.ID, []domain.Run{bound}, &current.Warnings)
	return current, errors.Join(eventErr, dispatchErr, advErr)
}

func (h *Hub) resolveExplicitGPUIDs(ctx context.Context, node domain.Node, requested []string, memoryMiB int64, reuse bool) ([]string, error) {
	if len(requested) == 0 {
		return nil, nil
	}
	var gpus []transport.GPUInfo
	if len(node.GPUs) > 0 {
		if err := json.Unmarshal(node.GPUs, &gpus); err != nil {
			return nil, fmt.Errorf("node %s probe GPUs: %w", node.Name, err)
		}
	}
	byUUID := make(map[string]transport.GPUInfo, len(gpus))
	byIndex := make(map[string]transport.GPUInfo, len(gpus))
	for _, gpu := range gpus {
		if gpu.UUID != "" {
			byUUID[gpu.UUID] = gpu
		}
		byIndex[strconv.Itoa(gpu.Index)] = gpu
	}

	resolved := make([]string, 0, len(requested))
	seen := make(map[string]bool, len(requested))
	for _, raw := range requested {
		if strings.TrimSpace(raw) == "" {
			return nil, fmt.Errorf("%w: GPU ID must be non-empty", domain.ErrInvalidArgument)
		}
		canonical := raw
		var matched *transport.GPUInfo
		if g, ok := byUUID[raw]; ok {
			canonical = g.UUID
			matched = &g
		} else if g, ok := byIndex[raw]; ok {
			if g.UUID != "" {
				canonical = g.UUID
			} else {
				canonical = strconv.Itoa(g.Index)
			}
			matched = &g
		} else if len(gpus) > 0 {
			return nil, fmt.Errorf("%w: GPU %q not found on node %s", domain.ErrNotFound, raw, node.Name)
		}
		if seen[canonical] {
			return nil, fmt.Errorf("%w: duplicate GPU %q", domain.ErrInvalidArgument, raw)
		}
		seen[canonical] = true
		if !reuse && matched != nil && len(matched.ExternalComputePIDs) > 0 {
			return nil, fmt.Errorf("%w: GPU %s on node %s has external compute PIDs %v", domain.ErrConflict, canonical, node.Name, matched.ExternalComputePIDs)
		}
		resolved = append(resolved, canonical)
	}

	if reuse {
		return resolved, nil
	}
	active, err := h.store.ListNodeReservations(ctx, node.ID)
	if err != nil {
		return nil, err
	}
	if len(gpus) == 0 && slices.ContainsFunc(active, func(r domain.Run) bool { return len(r.GPUIDs) > 0 }) {
		return nil, fmt.Errorf("%w: node %s has active GPU runs but no probed GPU inventory to verify explicit GPU IDs", domain.ErrConflict, node.Name)
	}
	// Reject incompatible explicit placement before creating a queued run.
	gpuRuns := 0
	for _, run := range active {
		if len(run.GPUIDs) > 0 {
			gpuRuns++
		}
	}
	if node.MaxConcurrentGPURuns > 0 && gpuRuns >= node.MaxConcurrentGPURuns {
		return nil, fmt.Errorf("%w: node %s already holds its limit of %d GPU runs", domain.ErrConflict, node.Name, node.MaxConcurrentGPURuns)
	}
	allocated := gpuAllocations(gpus, active)
	totals := gpuTotals(gpus)
	for _, id := range resolved {
		alloc := allocated[id]
		if alloc.Exclusive || (memoryMiB == 0 && alloc.ActiveRuns > 0) {
			return nil, fmt.Errorf("%w: GPU %s is already allocated on node %s", domain.ErrConflict, id, node.Name)
		}
		if memoryMiB > 0 && memoryMiB > totals[id]-alloc.ReservedMiB {
			return nil, fmt.Errorf("%w: GPU %s on node %s cannot reserve %d MiB", domain.ErrConflict, id, node.Name, memoryMiB)
		}
	}
	return resolved, nil
}

type dispatchRetryState struct {
	lastAttempt time.Time
	rejections  int
}

// Upload and dispatch are stages of the same replay attempt. Only fresh
// HTTP responses count as rejections. An uncertain result breaks the streak.
func (h *Hub) recordDispatchResultLocked(id string, attempt dispatchRetryState, retry bool, err error) bool {
	if retry && transport.IsResponseError(err) {
		attempt.rejections++
	} else {
		attempt.rejections = 0
	}
	h.dispatchAttempts[id] = attempt
	return attempt.rejections >= 3
}

func (h *Hub) failRejectedRunLocked(ctx context.Context, run domain.Run, cause error) (domain.Run, error) {
	now := h.cfg.Clock().UTC()
	return h.applyRunStateLocked(ctx, run.NodeID, store.UpdateRunStateParams{
		RunID: run.ID, Status: domain.RunStatusFailed, StateSeq: max(run.LastStateSeq+1, 1),
		EndedAt: &now, FailureReason: cause.Error(),
	}, "run_failed")
}

func (h *Hub) supportsSpec(node domain.Node, worker *workerConnection, spec transport.RunSpec) bool {
	return spec.EnvHash == "" && len(spec.DatasetRefs) == 0 && len(spec.RefBlobs) == 0 || h.workerVersion(node, worker) != ""
}

// dispatchRunLocked requires h.reconcileMu.Lock.
// May temporarily release and reacquire h.reconcileMu during I/O.
func (h *Hub) dispatchRunLocked(ctx context.Context, worker *workerConnection, node domain.Node, assigned domain.Run, spec transport.RunSpec, retry bool) (domain.Run, error) {
	if err := h.daemonCtx.Err(); err != nil {
		return assigned, err
	}
	if !h.supportsSpec(node, worker, spec) {
		return assigned, fmt.Errorf("%w: worker %s has no version for remote asset fields", domain.ErrPrecondition, node.Name)
	}
	// A probe can publish terminal state while Dispatch is in flight, or
	// the reply can be lost. Record the assignment before releasing the lock.
	// Replays must not erase a build probe that is already in the ledger.
	if len(assigned.ActualEnv) == 0 {
		env, err := actualEnvironment(spec, nil)
		if err != nil {
			return assigned, err
		}
		if _, _, err := h.store.UpdateRunState(ctx, store.UpdateRunStateParams{RunID: assigned.ID, ActualEnv: env}); err != nil {
			return assigned, err
		}
		assigned.ActualEnv = env
	}
	op := h.registerOperationLocked(ctx, assigned.ID)
	attempt := h.dispatchAttempts[assigned.ID]
	attempt.lastAttempt = h.cfg.Clock()
	h.dispatchAttempts[assigned.ID] = attempt
	stateCtx := op.ctx
	defer h.completeOperationLocked(op, assigned)

	// Dispatch observes both the request deadline and forced shutdown. The
	// deferred cancellation delivery uses only the operation lifetime.
	ctx, cancelDispatch := context.WithCancel(ctx)
	stop := context.AfterFunc(stateCtx, cancelDispatch)
	defer stop()
	defer cancelDispatch()
	h.reconcileMu.Unlock()
	select {
	case h.dispatchSlots <- struct{}{}:
	case <-ctx.Done():
		h.reconcileMu.Lock()
		return assigned, ctx.Err()
	case <-h.daemonCtx.Done():
		h.reconcileMu.Lock()
		return assigned, h.daemonCtx.Err()
	}
	// Both cases may be ready when a token becomes free at shutdown.
	if err := errors.Join(ctx.Err(), h.daemonCtx.Err()); err != nil {
		<-h.dispatchSlots
		h.reconcileMu.Lock()
		return assigned, err
	}
	var reply transport.DispatchResponse
	var err error

	if err == nil && stateCtx.Err() == nil {
		dispatchCtx := ctx
		var cancel context.CancelFunc
		if node.Mode.IsRemote() {
			dispatchCtx, cancel = context.WithTimeout(ctx, h.dispatchTimeout())
		}
		reply, err = worker.Dispatch(dispatchCtx, transport.DispatchRequest{Spec: spec})
		if stateCtx.Err() == nil {
			h.workerRPCFailed(dispatchCtx, node, worker, err)
		}
		if cancel != nil {
			cancel()
		}
	}
	<-h.dispatchSlots
	if stateCtx.Err() != nil {
		h.reconcileMu.Lock()
		return assigned, stateCtx.Err()
	}
	if errors.Is(err, domain.ErrNotFound) {
		worker.uploadMu.Lock()
		if stateCtx.Err() != nil {
			worker.uploadMu.Unlock()
			h.reconcileMu.Lock()
			return assigned, stateCtx.Err()
		}
		worker.uploaded = nil
		worker.uploadMu.Unlock()
		h.registry.clearCache(worker)
	}
	params := store.UpdateRunStateParams{RunID: assigned.ID, Status: reply.Status, StateSeq: reply.StateSeq, StartedAt: reply.StartTime}
	var envErr error
	if err == nil && stateCtx.Err() == nil {
		params.Warnings = h.datasetWarnings(node.ID, spec.DatasetRefs)
		preflight := reply.EnvPreflight
		if ar, ok := worker.WorkerRPC.(assetRPC); ok && len(preflight) == 0 && spec.EnvHash != "" {
			probeCtx, cancel := context.WithTimeout(stateCtx, h.cfg.ProbeTimeout)
			status, readErr := ar.EnvStatus(probeCtx, spec.EnvHash)
			h.workerRPCFailed(probeCtx, node, worker, readErr)
			cancel()
			if readErr == nil && len(status.Preflight) > 0 {
				readErr = domain.UnmarshalJSONNumbers(status.Preflight, &preflight)
			}
			if readErr != nil {
				preflight = nil
				envErr = fmt.Errorf("read environment preflight for run %s: %w", assigned.ID, readErr)
			}
		}
		if len(preflight) > 0 {
			params.ActualEnv, envErr = actualEnvironment(spec, preflight)
		}
	}
	h.reconcileMu.Lock()
	if stateCtx.Err() != nil {
		return assigned, stateCtx.Err()
	}
	// A probe or collector may already have advanced the run and removed
	// its retry state while dispatch was waiting for a response.
	_, tracked := h.dispatchAttempts[assigned.ID]
	rejected := tracked && h.recordDispatchResultLocked(assigned.ID, attempt, retry, err)

	if err == nil && (reply.RunID != assigned.ID || !reply.Status.Valid()) {
		err = fmt.Errorf("%w: invalid dispatch report for run %s", domain.ErrConflict, assigned.ID)
	}
	if err != nil {
		// A request deadline cannot undo delivery or prevent recording the uncertain outcome.
		eventCtx, cancel := context.WithTimeout(stateCtx, 5*time.Second)
		defer cancel()
		eventErr := h.event(eventCtx, "run_dispatch_uncertain", node.ID, assigned)
		if rejected && op.cancel == nil {
			run, stateErr := h.failRejectedRunLocked(eventCtx, assigned, err)
			return run, errors.Join(eventErr, stateErr)
		}
		return assigned, errors.Join(fmt.Errorf("dispatch run %s to %s: %w", assigned.ID, node.Name, err), eventErr)
	}

	if envErr != nil {
		params.Warnings = append(params.Warnings, envErr.Error())
	}
	current, err := h.applyWorkerReplyLocked(stateCtx, node, worker, params)
	if stateCtx.Err() != nil {
		return current, stateCtx.Err()
	}
	eventErr := h.event(stateCtx, "run_dispatched", node.ID, assigned)
	return current, errors.Join(err, eventErr)
}

// The build probe describes the prepared environment. Device visibility is
// a separate launch setting, including the empty string for CPU-only runs.
func actualEnvironment(spec transport.RunSpec, preflight map[string]any) (json.RawMessage, error) {
	source := "system"
	switch {
	case spec.EnvHash != "":
		source = "env_spec"
	case spec.VenvPath != "":
		source = "venv"
	case len(spec.Env) != 0:
		source = "explicit_env"
	}
	scope := "none"
	if len(preflight) > 0 {
		scope = "env_build"
	}
	env := map[string]any{
		"probe_scope": scope, "env_source": source,
		"assigned_gpu_ids":     append([]string{}, spec.GPUIDs...),
		"cuda_visible_devices": strings.Join(spec.GPUIDs, ","),
	}
	maps.Copy(env, preflight)
	return json.Marshal(env)
}

func mergeEnv(base, overrides map[string]string) map[string]string {
	env := make(map[string]string, len(base)+len(overrides))
	maps.Copy(env, base)
	maps.Copy(env, overrides)
	return env
}

func prepareRunIdentity(run *domain.Run, variantKey string, cfg domain.ExperimentConfig, inputs domain.RunInputs, venv string, env map[string]string, bindings []domain.UpstreamBinding) error {
	run.DatasetManifests, run.BaseWeightsSHA256 = inputs.DatasetManifests, inputs.BaseWeightsSHA256
	run.Warnings = append(run.Warnings, inputs.Warnings...)
	declaredEnv, err := domain.CanonicalJSON(struct {
		Spec     *domain.EnvSpec   `json:"spec,omitempty"`
		VenvPath string            `json:"venv_path,omitempty"`
		Env      map[string]string `json:"env"`
	}{cfg.EnvSpec, venv, env})
	if err != nil {
		return err
	}
	run.DeclaredEnvHash = fmt.Sprintf("%x", sha256.Sum256(declaredEnv))
	upstream := make(map[string]string, len(bindings))
	for _, b := range bindings {
		if b.ArtifactSHA256 != "" {
			upstream[b.Alias] = b.ArtifactSHA256
		}
	}
	run.Fingerprint, err = domain.ComputeFingerprint(domain.FingerprintInput{
		CodeTreeHash: run.CodeTreeHash, StepName: run.StepName, Command: run.Command, MatrixVars: run.MatrixVars,
		DeclaredEnvHash: run.DeclaredEnvHash, DatasetManifests: run.DatasetManifests,
		BaseWeightsSHA256: run.BaseWeightsSHA256, IgnoreArgs: cfg.FingerprintIgnoreArgs, UpstreamSHA256: upstream,
	})
	if err != nil {
		return err
	}
	run.IdempotencyKey, err = domain.ComputeIdempotencyKey(domain.IdempotencyKeyInput{
		ExperimentID: run.ExperimentID, VariantKey: variantKey, CodeTreeHash: run.CodeTreeHash, StepName: run.StepName,
		MatrixVars: run.MatrixVars, ResolvedCommand: run.Command, DeclaredEnvHash: run.DeclaredEnvHash,
		DatasetManifests: run.DatasetManifests, BaseWeightsSHA256: run.BaseWeightsSHA256, UpstreamBindings: bindings,
	})
	return err
}

func (h *Hub) prepareLocalRunAssets(ctx context.Context, worker *workerConnection, node domain.Node, tree string, weights []transport.BlobRef, resetBackoff bool) error {
	if err := h.ensureRunTree(ctx, worker, node, tree); err != nil {
		return err
	}
	for _, weight := range weights {
		if err := h.ensureBaseWeight(ctx, worker, node, weight.SHA256, false, resetBackoff); err != nil {
			return err
		}
	}
	return nil
}

func baseWeightRefs(run domain.Run) []transport.BlobRef {
	weights := make([]transport.BlobRef, 0, len(run.BaseWeightsSHA256))
	for _, name := range slices.Sorted(maps.Keys(run.BaseWeightsSHA256)) {
		weights = append(weights, transport.BlobRef{Name: name, SHA256: run.BaseWeightsSHA256[name]})
	}
	return weights
}

func makeRunSpec(run domain.Run, experiment, variant string, node domain.Node, meta runMetadata, sources map[scheduler.AssetKey]assetSource) (transport.RunSpec, error) {
	spec := meta.Spec
	spec.RunID, spec.RunName = run.ID, experiment+"/"+variant+"/r"+strconv.Itoa(run.SeqNum)
	spec.ExperimentID, spec.CodeTreeHash = run.ExperimentID, run.CodeTreeHash
	spec.Command, spec.MatrixVars, spec.GPUIDs = run.Command, run.MatrixVars, run.GPUIDs
	spec.BaseWeights = baseWeightRefs(run)
	if node.Mode.IsRemote() {
		spec.DataDirs = nil
		spec.DatasetRefs = nil
		for _, name := range slices.Sorted(maps.Keys(run.DatasetManifests)) {
			spec.DatasetRefs = append(spec.DatasetRefs, transport.DatasetRef{Name: name, ManifestHash: run.DatasetManifests[name]})
		}
	}
	for key := range sources {
		if key.Kind == scheduler.AssetKindEnv {
			if strings.HasPrefix(key.ID, "env_files-") {
				return transport.RunSpec{}, fmt.Errorf("%w: env_files unavailable for run %s", domain.ErrPrecondition, run.ID)
			}
			spec.EnvHash, spec.VenvPath = key.ID, ""
			break
		}
	}
	return spec, nil
}

func (h *Hub) targetNode(ctx context.Context, name string) (domain.Node, error) {
	if name != "" {
		return h.store.GetNodeByName(ctx, name)
	}
	nodes, err := h.store.ListNodes(ctx, false)
	if err != nil {
		return domain.Node{}, err
	}
	for _, node := range nodes {
		if node.Status == domain.NodeStatusOnline {
			return node, nil
		}
	}
	for _, node := range nodes {
		if node.Mode == domain.NodeModeLocal && node.Status != domain.NodeStatusDraining && node.Status != domain.NodeStatusRetired {
			return node, nil
		}
	}
	return domain.Node{}, fmt.Errorf("%w: no worker node is available", domain.ErrNotFound)
}
