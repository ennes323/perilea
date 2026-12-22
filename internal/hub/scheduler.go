package hub

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"

	"github.com/ennes323/perilea/internal/domain"
	"github.com/ennes323/perilea/internal/scheduler"
	"github.com/ennes323/perilea/internal/transport"
)

// Only immutable specs are shared within a pass. Plan status is always read separately.
type planSpecs map[string]domain.SavedPlanSpec

func (cache planSpecs) get(plan domain.Plan) (domain.SavedPlanSpec, error) {
	if spec, ok := cache[plan.ID]; ok {
		return spec, nil
	}
	spec, err := decodeSavedPlanSpec(plan)
	if err != nil {
		return spec, err
	}
	if cache != nil {
		cache[plan.ID] = spec
	}
	return spec, nil
}

func (h *Hub) runMetadata(ctx context.Context, run domain.Run, plan domain.Plan) (runMetadata, error) {
	return h.readRunMetadata(ctx, run, plan, nil, true)
}

func (h *Hub) runMetadataForPass(ctx context.Context, run domain.Run, plan domain.Plan, cache planSpecs) (runMetadata, error) {
	return h.readRunMetadata(ctx, run, plan, cache, true)
}

// Preview and reuse lookups must not populate the metadata cache.
func (h *Hub) readRunMetadata(ctx context.Context, run domain.Run, plan domain.Plan, cache planSpecs, persist bool) (runMetadata, error) {
	if run.CreatedByPlanID == "" {
		meta, ok, err := h.loadRunMetadata(run.ID)
		if err != nil {
			return runMetadata{}, err
		}
		if ok {
			return meta, nil
		}
		return runMetadata{GPUsRequired: len(run.GPUIDs), GPUMemoryMiB: run.GPUMemoryMiB}, nil
	}
	if plan.ID == "" {
		var err error
		plan, err = h.store.GetPlanByID(ctx, run.CreatedByPlanID)
		if err != nil {
			return runMetadata{}, err
		}
	}
	saved, err := cache.get(plan)
	if err != nil {
		return runMetadata{}, err
	}
	step, err := planStep(saved, run.StepName)
	if err != nil {
		return runMetadata{}, err
	}
	if len(step.Nodes) > 0 {
		meta, ok, err := h.loadRunMetadata(run.ID)
		if err != nil || ok {
			return meta, err
		}
	}
	allowedNodes, err := planStepPlacement(saved, step)
	if err != nil {
		return runMetadata{}, err
	}
	artifacts := make([]transport.ArtifactSpec, 0, len(step.Artifacts))
	for _, artifact := range step.Artifacts {
		artifacts = append(artifacts, transport.ArtifactSpec{Name: artifact.Name, Path: artifact.Path})
	}
	meta := runMetadata{
		GPUsRequired: step.GPUs, AllowedNodes: allowedNodes,
		GPUMemoryMiB: step.GPUMemoryMiB, GPUPacking: saved.Scheduling.EffectiveGPUPacking(),
		EnvSpec: saved.Config.EnvSpec, Datasets: saved.Config.Datasets,
		PreferSameNodeForDeps: saved.Scheduling.PreferSameNodeForDeps,
		Spec: transport.RunSpec{
			Env: mergeEnv(saved.Config.Env, step.Env), VenvPath: step.VenvPath, DataDirs: saved.Inputs.DataDirs,
			ResultFiles: planResultFiles(saved.Config, step), Artifacts: artifacts, StallTimeoutSeconds: step.StallTimeoutSeconds,
		},
	}
	if persist && len(step.Nodes) > 0 && !run.Status.IsTerminal() {
		return meta, h.saveRunMetadata(run.ID, meta)
	}
	return meta, nil
}

func (h *Hub) ScheduleOnce(ctx context.Context) error {
	h.reconcileMu.Lock()
	defer h.reconcileMu.Unlock()
	return h.scheduleRequestLocked(ctx)
}

// scheduleOnceLocked requires h.reconcileMu.Lock.
// May temporarily release and reacquire h.reconcileMu during I/O via scheduleReadyLocked.
func (h *Hub) scheduleOnceLocked(ctx context.Context) error {
	h.dirtyPlans = true
	return h.scheduleReadyLocked(ctx, nil)
}

// scheduleReadyLocked requires h.reconcileMu.Lock.
// May temporarily release and reacquire h.reconcileMu during I/O.
// A background pass may use only its freshly probed nodes.
func (h *Hub) scheduleReadyLocked(ctx context.Context, fresh map[string]*workerConnection) error {
	var scheduleErr error
	excluded := make(map[string]bool)
	specs := make(planSpecs)
	for {
		if h.dirtyPlans {
			scheduleErr = errors.Join(scheduleErr, h.advancePlansForPassLocked(ctx, specs))
		}
		// Release for placement, uploads, preparation and dispatch. Each scheduleDispatch
		// locks independently to check the node, expected connection, endpoint, online
		// status, GPUs, instance, applicable plan slot and assignment conflicts.
		// The next iteration rechecks dirtyPlans under lock.
		h.reconcileMu.Unlock()
		progress, err := h.dispatchQueued(ctx, excluded, specs, fresh)
		h.reconcileMu.Lock()
		scheduleErr = errors.Join(scheduleErr, err)
		if err := h.schedulingError(ctx); err != nil {
			return errors.Join(scheduleErr, err)
		}
		if !progress {
			return scheduleErr
		}
	}
}

func parallelFor(n int, fn func(int)) {
	if n == 1 {
		fn(0)
		return
	}
	var wg sync.WaitGroup
	jobs := make(chan int)
	for range min(n, 8) {
		wg.Go(func() {
			for i := range jobs {
				fn(i)
			}
		})
	}
	for i := range n {
		jobs <- i
	}
	close(jobs)
	wg.Wait()
}

type queuedDispatch struct {
	run     domain.Run
	meta    runMetadata
	deps    []domain.RunDep
	sources map[scheduler.AssetKey]assetSource
}

// No new queue reads or assignments once shutdown starts. The request
// context can outlive daemonCtx until the shared drain deadline.
func (h *Hub) schedulingError(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	return h.daemonCtx.Err()
}

func (h *Hub) dispatchQueued(ctx context.Context, excluded map[string]bool, specs planSpecs, fresh map[string]*workerConnection) (bool, error) {
	if err := h.schedulingError(ctx); err != nil {
		return false, err
	}
	runs, err := h.store.ListRunsByStatus(ctx, domain.RunStatusQueued)
	if err != nil || len(runs) == 0 {
		return false, err
	}
	runIDs := make([]string, 0, len(runs))
	var planIDs []string
	for _, run := range runs {
		if excluded[run.ID] {
			continue
		}
		runIDs = append(runIDs, run.ID)
		if run.CreatedByPlanID != "" {
			planIDs = append(planIDs, run.CreatedByPlanID)
		}
	}
	if len(runIDs) == 0 {
		return false, nil
	}
	var plans map[string]domain.Plan
	if len(planIDs) > 0 {
		plans, err = h.store.GetPlansByIDs(ctx, planIDs)
		if err != nil {
			return false, err
		}
	}
	depsByRun, err := h.store.ListRunDepsByRunIDs(ctx, runIDs)
	if err != nil {
		return false, err
	}
	var upstreamIDs, shas []string
	for _, deps := range depsByRun {
		for _, dep := range deps {
			upstreamIDs = append(upstreamIDs, dep.DependsOnRunID)
			if dep.ArtifactSHA256 != "" {
				shas = append(shas, dep.ArtifactSHA256)
			}
		}
	}
	upstream, err := getRunsMap(ctx, h.store, upstreamIDs, nil)
	if err != nil {
		return false, err
	}
	queued := make([]scheduler.QueuedRun, 0, len(runIDs))
	pending := make(map[string]queuedDispatch, len(runIDs))
	var locations map[string][]domain.ArtifactLocation
	if len(shas) > 0 {
		locations, err = h.store.ListArtifactLocationsBySHAs(ctx, shas)
		if err != nil {
			return false, err
		}
	}
	allSources := make(map[scheduler.AssetKey]assetSource)
	var dispatchErr error
	exclude := func(id string, err error) {
		excluded[id] = true
		if err != nil {
			dispatchErr = errors.Join(dispatchErr, fmt.Errorf("schedule run %s: %w", id, err))
		}
	}
runsLoop:
	for _, run := range runs {
		if err := h.schedulingError(ctx); err != nil {
			return false, errors.Join(dispatchErr, err)
		}
		if excluded[run.ID] {
			continue
		}
		var plan domain.Plan
		var meta runMetadata
		if run.CreatedByPlanID != "" {
			plan = plans[run.CreatedByPlanID]
			if plan.ID == "" {
				exclude(run.ID, fmt.Errorf("%w: plan %s", domain.ErrNotFound, run.CreatedByPlanID))
				continue
			}
			if plan.Status != domain.PlanStatusActive {
				active, err := h.hasActivePlanSlot(ctx, run.ID)
				if err != nil {
					exclude(run.ID, err)
					continue
				}
				if !active {
					continue
				}
			}
			meta, err = h.runMetadataForPass(ctx, run, plan, specs)
			if err != nil {
				exclude(run.ID, err)
				continue
			}
		} else {
			var known bool
			meta, known, err = h.loadRunMetadata(run.ID)
			if err != nil {
				exclude(run.ID, err)
				continue
			}
			if !known {
				continue
			}
		}
		if meta.GPUMemoryMiB == 0 {
			meta.GPUMemoryMiB = run.GPUMemoryMiB
		}
		deps := depsByRun[run.ID]
		q := scheduler.QueuedRun{
			Run: run, GPUsRequired: meta.GPUsRequired, AllowedNodes: meta.AllowedNodes,
			GPUMemoryMiB: meta.GPUMemoryMiB, GPUPacking: meta.GPUPacking,
			LocalOnly: run.Scope == domain.RunScopePlan,
		}
		for _, dep := range deps {
			if meta.PreferSameNodeForDeps {
				up, ok := upstream[dep.DependsOnRunID]
				if !ok {
					exclude(run.ID, fmt.Errorf("%w: upstream run %s", domain.ErrNotFound, dep.DependsOnRunID))
					continue runsLoop
				}
				if up.NodeID != "" && !slices.Contains(q.PreferredNodeIDs, up.NodeID) {
					q.PreferredNodeIDs = append(q.PreferredNodeIDs, up.NodeID)
				}
			}
			sha := dep.ArtifactSHA256
			if sha == "" || slices.Contains(q.RequiredArtifactSHAs, sha) {
				continue
			}
			q.RequiredArtifactSHAs = append(q.RequiredArtifactSHAs, sha)
		}
		sources, err := h.runAssetSources(ctx, run, meta, deps)
		if err != nil {
			exclude(run.ID, err)
			continue
		}
		q.RequiredAssets = orderedAssetKeys(sources)
		maps.Copy(allSources, sources)
		pending[run.ID] = queuedDispatch{run: run, meta: meta, deps: deps, sources: sources}
		queued = append(queued, q)
	}
	if err := h.schedulingError(ctx); err != nil {
		return false, errors.Join(dispatchErr, err)
	}
	if len(queued) == 0 {
		return false, dispatchErr
	}

	nodesByID, snapshots, err := h.placementSnapshots(ctx, locations, allSources, fresh)
	if err != nil {
		return false, errors.Join(dispatchErr, err)
	}
	capacity := snapshots
	if fresh != nil {
		capacity = capacitySnapshots(slices.Collect(maps.Values(nodesByID)))
	}
	if err := h.reportCapacity(ctx, queued, capacity); err != nil {
		dispatchErr = errors.Join(dispatchErr, err)
	}
	// Only assignment retries need the updated reservations. PlanPrepare applies
	// the successful assignments itself against the original snapshots.
	dispatchNodes := slices.Clone(snapshots)
	snapshotIdx := make(map[string]int, len(snapshots))
	for i, s := range snapshots {
		snapshotIdx[s.Node.ID] = i
		dispatchNodes[i].GPUAllocations = maps.Clone(s.GPUAllocations)
	}
	var assigned []scheduler.Assignment
	opts := scheduler.AssignOptions{}
	for {
		eligible := make([]scheduler.QueuedRun, 0, len(queued))
		for _, q := range queued {
			if !excluded[q.Run.ID] {
				eligible = append(eligible, q)
			}
		}
		if len(eligible) == 0 {
			break
		}
		assignments := scheduler.Assign(eligible, dispatchNodes, opts)
		if len(assignments) == 0 {
			break
		}
		retryRemaining := false
		starts := make([]bool, len(assignments))
		errs := make([]error, len(assignments))
		parallelFor(len(assignments), func(i int) {
			a := assignments[i]
			starts[i], errs[i] = h.scheduleDispatch(ctx, a, nodesByID[a.NodeID], pending[a.RunID], locations, nodesByID, fresh[a.NodeID])
		})
		for i, a := range assignments {
			exclude(a.RunID, errs[i])
			if starts[i] {
				assigned = append(assigned, a)
				idx := snapshotIdx[a.NodeID]
				if len(a.GPUIDs) > 0 {
					dispatchNodes[idx].ActiveGPURuns++
				}
				for _, gpuID := range a.GPUIDs {
					reserveGPU(dispatchNodes[idx].GPUAllocations, gpuID, pending[a.RunID].meta.GPUMemoryMiB)
				}
			} else {
				// A concurrent pass can win the same run on a different node.
				retryRemaining = true
			}
		}
		if !retryRemaining || h.schedulingError(ctx) != nil {
			break
		}
	}
	if err := h.schedulingError(ctx); err != nil {
		return len(assigned) > 0, errors.Join(dispatchErr, err)
	}
	for i := range snapshots {
		snapshots[i].PreparingAssets = h.prep.Preparing(snapshots[i].Node.ID)
	}
	preparing := h.prepareCandidates(queued, snapshots)
	for _, req := range scheduler.PlanPrepare(preparing, snapshots, assigned, opts) {
		if excluded[req.RunID] {
			continue
		}
		node := nodesByID[req.NodeID]
		q := pending[req.RunID]
		for _, key := range req.Missing {
			if err := h.schedulingError(ctx); err != nil {
				return len(assigned) > 0, errors.Join(dispatchErr, err)
			}
			if err := h.prep.reportBlocked(ctx, q.run, prepareKey{node.ID, key}); err != nil {
				exclude(req.RunID, err)
				break
			}
			h.prep.Start(node, key, q.sources[key])
		}
	}
	return len(assigned) > 0, dispatchErr
}

// Prefer candidates that understand every required RunSpec field. Retain the
// original candidates when no compatible node can prepare the run so it reports a failure.
func (h *Hub) prepareCandidates(queued []scheduler.QueuedRun, snapshots []scheduler.NodeSnapshot) []scheduler.QueuedRun {
	modern := make(map[string]bool, len(snapshots))
	for _, snapshot := range snapshots {
		modern[snapshot.Node.ID] = h.workerVersion(snapshot.Node, nil) != ""
	}
	for i, run := range queued {
		var compatible []string
		for _, snapshot := range snapshots {
			node := snapshot.Node
			if (run.LocalOnly && node.Mode != domain.NodeModeLocal) || len(snapshot.GPUs) < run.GPUsRequired ||
				((snapshot.RAMAvailKnown || snapshot.RAMAvailMiB != 0) && snapshot.RAMAvailMiB < domain.DefaultMinRAMAvailMiB) {
				continue
			}
			if len(run.AllowedNodes) > 0 && !slices.Contains(run.AllowedNodes, "auto") &&
				!slices.Contains(run.AllowedNodes, node.Name) && !slices.Contains(run.AllowedNodes, node.ID) {
				continue
			}
			if !modern[node.ID] && slices.ContainsFunc(run.RequiredAssets, func(key scheduler.AssetKey) bool {
				return !snapshot.ReadyAssets[key] && (key.Kind == scheduler.AssetKindEnv ||
					key.Kind == scheduler.AssetKindDataset || key.Kind == scheduler.AssetKindArtifact)
			}) {
				continue
			}
			compatible = append(compatible, node.ID)
		}
		if len(compatible) > 0 {
			queued[i].AllowedNodes = compatible
		}
	}
	return queued
}

func (h *Hub) hasActivePlanSlot(ctx context.Context, runID string) (bool, error) {
	var active bool
	err := h.store.ReaderDB().QueryRowContext(ctx, `SELECT EXISTS (
        SELECT 1 FROM plan_slots s JOIN plans p ON p.id = s.plan_id
        WHERE s.current_run_id = ? AND s.status = 'active' AND p.status = 'active')`, runID).Scan(&active)
	return active, err
}

func (h *Hub) nodeSnapshot(ctx context.Context, node domain.Node, nodes map[string]domain.Node, locations map[string][]domain.ArtifactLocation, sources map[scheduler.AssetKey]assetSource) (scheduler.NodeSnapshot, error) {
	snapshot := scheduler.NodeSnapshot{
		Node: node, AllocatedGPUIDs: make(map[string]bool), CachedArtifactSHAs: make(map[string]bool),
	}
	var gpus []transport.GPUInfo
	var host transport.HostResources
	var cache transport.WorkerCacheSummary
	for _, input := range []struct {
		data json.RawMessage
		dest any
	}{{node.GPUs, &gpus}, {node.Resources, &host}, {node.Cache, &cache}} {
		if len(input.data) > 0 {
			if err := json.Unmarshal(input.data, input.dest); err != nil {
				return snapshot, fmt.Errorf("node %s probe: %w", node.Name, err)
			}
		}
	}
	snapshot.RAMAvailKnown = host.RAMAvailKnown
	snapshot.RAMAvailMiB, snapshot.DiskAvailGiB = host.RAMAvailMiB, host.DiskAvailGiB
	for _, gpu := range gpus {
		snapshot.GPUs = append(snapshot.GPUs, gpuSnapshot(gpu))
	}
	index := indexWorkerCache(cache)
	snapshot.CachedTreeHashes, snapshot.CachedBlobHashes = index.trees, index.blobs
	snapshot.PreparingAssets = h.prep.Preparing(node.ID)
	snapshot.ReadyAssets = index.ready(node.Mode == domain.NodeModeLocal, h.workerVersion(node, nil) != "", snapshot.PreparingAssets, sources)
	for key := range sources {
		if key.Kind == scheduler.AssetKindArtifact && artifactRef(node, nodes, locations[key.ID]) != "" {
			snapshot.ReadyAssets[key] = true
		}
	}
	for sha, copies := range locations {
		for _, loc := range copies {
			if loc.State == domain.ArtifactLocationStatePresent && loc.LocationKind == domain.ArtifactLocationKindWorker && loc.NodeID == node.ID {
				snapshot.CachedArtifactSHAs[sha] = true
				break
			}
		}
	}
	active, err := h.store.ListActiveRunsByNode(ctx, node.ID)
	if err != nil {
		return snapshot, err
	}
	for _, run := range active {
		if len(run.GPUIDs) > 0 {
			snapshot.ActiveGPURuns++
		}
	}
	snapshot.GPUAllocations = gpuAllocations(gpus, active)
	for id, alloc := range snapshot.GPUAllocations {
		if alloc.Exclusive {
			snapshot.AllocatedGPUIDs[id] = true
		}
	}
	return snapshot, nil
}

func reserveGPU(allocations map[string]scheduler.GPUAllocation, id string, memoryMiB int64) {
	alloc := allocations[id]
	alloc.ActiveRuns++
	if memoryMiB <= 0 {
		alloc.Exclusive = true
	} else {
		alloc.ReservedMiB += memoryMiB
	}
	allocations[id] = alloc
}

// Keep index aliases for runs assigned before a probe supplied a UUID.
func gpuAllocations(gpus []transport.GPUInfo, active []domain.Run) map[string]scheduler.GPUAllocation {
	allocations := make(map[string]scheduler.GPUAllocation)
	for _, run := range active {
		for _, id := range run.GPUIDs {
			reserveGPU(allocations, id, run.GPUMemoryMiB)
		}
	}
	for _, gpu := range gpus {
		index := strconv.Itoa(gpu.Index)
		byIndex, ok := allocations[index]
		if !ok || gpu.UUID == "" || index == gpu.UUID {
			continue
		}
		alloc := allocations[gpu.UUID]
		alloc.ActiveRuns += byIndex.ActiveRuns
		alloc.ReservedMiB += byIndex.ReservedMiB
		alloc.Exclusive = alloc.Exclusive || byIndex.Exclusive
		allocations[gpu.UUID], allocations[index] = alloc, alloc
	}
	return allocations
}

func gpuTotals(gpus []transport.GPUInfo) map[string]int64 {
	totals := make(map[string]int64, 2*len(gpus))
	for _, gpu := range gpus {
		totals[strconv.Itoa(gpu.Index)] = gpu.VRAMTotalMiB
		if gpu.UUID != "" {
			totals[gpu.UUID] = gpu.VRAMTotalMiB
		}
	}
	return totals
}

// assignRunLocked requires h.reconcileMu.Lock.
func (h *Hub) assignRunLocked(ctx context.Context, runID string, node domain.Node, gpuIDs []string, memoryMiB int64) (domain.Run, error) {
	var totals map[string]int64
	var warning string
	if memoryMiB > 0 {
		var gpus []transport.GPUInfo
		if err := json.Unmarshal(node.GPUs, &gpus); err != nil {
			return domain.Run{}, fmt.Errorf("node %s probe GPUs: %w", node.Name, err)
		}
		totals = gpuTotals(gpus)
		warnIDs := gpuIDs
		if active, err := h.store.ListActiveRunsByNode(ctx, node.ID); err == nil {
			allocs := gpuAllocations(gpus, active)
			var shared []string
			for _, id := range gpuIDs {
				if allocs[id].ActiveRuns > 0 {
					shared = append(shared, id)
				}
			}
			if len(shared) > 0 {
				warnIDs = shared
			}
		}
		warning = "shared_gpu: co-scheduled with other Perilea run(s) on GPU " + strings.Join(warnIDs, ",")
	}
	run, _, err := h.store.AssignRunWithMemory(ctx, runID, node.ID, gpuIDs, memoryMiB, totals, warning)
	return run, err
}

// An index belongs to one probe snapshot. Never reuse it across the
// unlocked upload interval or for the final assignment check.
type workerCacheIndex struct {
	trees, blobs, envs map[string]bool
	datasets           map[scheduler.AssetKey]bool
}

func hashSet(hashes []string) map[string]bool {
	set := make(map[string]bool, len(hashes))
	for _, hash := range hashes {
		set[hash] = true
	}
	return set
}

func indexWorkerCache(cache transport.WorkerCacheSummary) workerCacheIndex {
	index := workerCacheIndex{
		trees: hashSet(cache.TreeHashes), blobs: hashSet(cache.BlobHashes), envs: hashSet(cache.EnvHashes),
		datasets: make(map[scheduler.AssetKey]bool, len(cache.Datasets)),
	}
	for _, ref := range cache.Datasets {
		index.datasets[datasetAssetKey(ref.Name, ref.ManifestHash)] = true
	}
	return index
}

func (h *Hub) readyCacheAssets(node domain.Node, index workerCacheIndex, sources map[scheduler.AssetKey]assetSource) map[scheduler.AssetKey]bool {
	return index.ready(node.Mode == domain.NodeModeLocal, h.workerVersion(node, nil) != "", h.prep.Preparing(node.ID), sources)
}

func readySliceAsset(local, modern bool, preparing map[scheduler.AssetKey]bool, cache transport.WorkerCacheSummary, key scheduler.AssetKey) bool {
	switch key.Kind {
	case scheduler.AssetKindTree:
		return local || slices.Contains(cache.TreeHashes, key.ID)
	case scheduler.AssetKindBlob:
		return local || slices.Contains(cache.BlobHashes, key.ID)
	case scheduler.AssetKindEnv:
		return modern && !preparing[key] && slices.Contains(cache.EnvHashes, key.ID)
	case scheduler.AssetKindDataset:
		return local || (modern && !preparing[key] && slices.ContainsFunc(cache.Datasets, func(ref transport.DatasetRef) bool {
			return datasetAssetKey(ref.Name, ref.ManifestHash) == key
		}))
	case scheduler.AssetKindArtifact:
		return modern && !preparing[key] && slices.Contains(cache.BlobHashes, key.ID)
	default:
		return false
	}
}

func (index workerCacheIndex) ready(local, modern bool, preparing map[scheduler.AssetKey]bool, sources map[scheduler.AssetKey]assetSource) map[scheduler.AssetKey]bool {
	ready := make(map[scheduler.AssetKey]bool, len(sources))
	for key := range sources {
		switch key.Kind {
		case scheduler.AssetKindTree:
			ready[key] = local || index.trees[key.ID]
		case scheduler.AssetKindBlob:
			ready[key] = local || index.blobs[key.ID]
		case scheduler.AssetKindEnv:
			ready[key] = modern && !preparing[key] && index.envs[key.ID]
		case scheduler.AssetKindDataset:
			ready[key] = local || (modern && !preparing[key] && index.datasets[key])
		case scheduler.AssetKindArtifact:
			ready[key] = modern && !preparing[key] && index.blobs[key.ID]
		}
	}
	return ready
}

type upstreamArtifacts struct {
	byRun     map[string][]domain.Artifact
	locations map[string][]domain.ArtifactLocation
}

// Keep these reads local to one verification. Dispatch must observe changes
// to collected files and locations since the plan bound the run.
func (h *Hub) readUpstreamArtifacts(ctx context.Context, ids []string) (upstreamArtifacts, error) {
	if len(ids) == 0 {
		return upstreamArtifacts{}, nil
	}
	byRun, err := h.store.ListArtifactsByRunIDs(ctx, ids)
	if err != nil {
		return upstreamArtifacts{}, err
	}
	var artIDs []string
	for _, arts := range byRun {
		for _, art := range arts {
			artIDs = append(artIDs, art.ID)
		}
	}
	batch := upstreamArtifacts{byRun: byRun}
	if len(artIDs) != 0 {
		batch.locations, err = h.store.ListArtifactLocationsByArtifactIDs(ctx, artIDs)
	}
	return batch, err
}

func (a upstreamArtifacts) lookup(runID, name string) (domain.Artifact, error) {
	arts := a.byRun[runID]
	i, ok := slices.BinarySearchFunc(arts, name, func(art domain.Artifact, key string) int { return strings.Compare(art.Name, key) })
	if !ok {
		return domain.Artifact{}, fmt.Errorf("%w: artifact %q", domain.ErrNotFound, runID+"/"+name)
	}
	return arts[i], nil
}

func (a upstreamArtifacts) artifactBlobRef(dep domain.RunDep) (transport.BlobRef, error) {
	artifact, err := a.lookup(dep.DependsOnRunID, dep.ArtifactName)
	if err != nil {
		return transport.BlobRef{}, err
	}
	if artifact.SHA256 != dep.ArtifactSHA256 {
		return transport.BlobRef{}, fmt.Errorf("%w: artifact %q of run %s changed SHA-256", domain.ErrConflict, dep.ArtifactName, dep.DependsOnRunID)
	}
	locations := a.locations[artifact.ID]
	// A deleted location still records the producer's filename for a cached blob.
	for _, loc := range locations {
		if loc.LocationKind == domain.ArtifactLocationKindWorker {
			return transport.BlobRef{Name: filepath.Base(loc.AbsPath), SHA256: dep.ArtifactSHA256}, nil
		}
	}
	if len(locations) > 0 {
		return transport.BlobRef{Name: filepath.Base(locations[0].AbsPath), SHA256: dep.ArtifactSHA256}, nil
	}
	return transport.BlobRef{}, fmt.Errorf("%w: no filename for artifact %q of run %s", domain.ErrNotFound, dep.ArtifactName, dep.DependsOnRunID)
}

func gpuSnapshot(gpu transport.GPUInfo) scheduler.NodeGPU {
	return scheduler.NodeGPU{
		Index: gpu.Index, UUID: gpu.UUID, UtilPercent: gpu.UtilPercent,
		VRAMUsedMiB: gpu.VRAMUsedMiB, VRAMTotalMiB: gpu.VRAMTotalMiB, ExternalComputePIDs: gpu.ExternalComputePIDs,
	}
}

func (h *Hub) scheduleDispatch(ctx context.Context, a scheduler.Assignment, node domain.Node, q queuedDispatch, locations map[string][]domain.ArtifactLocation, nodes map[string]domain.Node, expected *workerConnection) (bool, error) {
	if err := h.schedulingError(ctx); err != nil {
		return false, err
	}
	run := q.run
	spec, err := h.buildDispatchSpec(ctx, run, node, q, locations, nodes)
	if err != nil {
		return false, err
	}
	if err := h.schedulingError(ctx); err != nil {
		return false, err
	}
	worker, err := h.workerFor(ctx, node)
	if err != nil {
		return false, err
	}
	if err := h.schedulingError(ctx); err != nil {
		return false, err
	}
	var beforeUpload transport.WorkerCacheSummary
	if node.Mode == domain.NodeModeLocal {
		beforeUpload = h.registry.cache(worker)
		if err := h.prepareLocalRunAssets(ctx, worker, node, run.CodeTreeHash, spec.BaseWeights, false); err != nil {
			return false, err
		}
		if ok, err := h.verifyLocalDatasets(ctx, node, run, q.meta); err != nil || !ok {
			return false, err
		}
	}
	h.reconcileMu.Lock()
	defer h.reconcileMu.Unlock()
	if err := h.schedulingError(ctx); err != nil {
		return false, err
	}
	current, err := h.store.GetNodeByID(ctx, node.ID)
	if err != nil {
		return false, err
	}
	connected := h.registry.current(node.ID) == worker
	if !connected || (expected != nil && expected != worker) || !sameWorkerEndpoint(current, node) || current.Status != domain.NodeStatusOnline || string(current.GPUs) != string(node.GPUs) || current.InstanceID != node.InstanceID {
		return false, nil
	}
	ready, err := h.dispatchReadyLocked(current, worker, beforeUpload, spec, q.sources)
	if err != nil || !ready {
		return false, err
	}
	if run.CreatedByPlanID != "" {
		active, err := h.hasActivePlanSlot(ctx, run.ID)
		if err != nil || !active {
			return false, err
		}
	}
	run, err = h.assignRunLocked(ctx, run.ID, current, a.GPUIDs, q.meta.GPUMemoryMiB)
	if errors.Is(err, domain.ErrConflict) {
		return false, nil
	}
	if err != nil {
		return false, err
	}

	spec.GPUIDs = run.GPUIDs
	_, err = h.dispatchRunLocked(ctx, worker, current, run, spec, false)
	return true, err
}

// dispatchReadyLocked requires h.reconcileMu.Lock.
func (h *Hub) dispatchReadyLocked(current domain.Node, worker *workerConnection, beforeUpload transport.WorkerCacheSummary, spec transport.RunSpec, sources map[scheduler.AssetKey]assetSource) (bool, error) {
	// A probe on the same connection can invalidate inputs during upload.
	// Match dispatchRunLocked's version guard before reserving GPUs.
	if (spec.EnvHash != "" || len(spec.DatasetRefs) > 0 || len(spec.RefBlobs) > 0) && h.workerVersion(current, worker) == "" {
		return false, nil
	}
	var cache transport.WorkerCacheSummary
	if len(current.Cache) > 0 {
		if err := json.Unmarshal(current.Cache, &cache); err != nil {
			return false, fmt.Errorf("node %s probe cache: %w", current.Name, err)
		}
	}
	// Avoid allocating full cache hash maps under reconcileMu for small single-run checks.
	if len(sources) <= 8 && len(spec.BaseWeights) <= 8 && len(spec.RefBlobs) <= 8 {
		local := current.Mode == domain.NodeModeLocal
		if local {
			if slices.Contains(beforeUpload.TreeHashes, spec.CodeTreeHash) && !slices.Contains(cache.TreeHashes, spec.CodeTreeHash) {
				return false, nil
			}
			for _, weight := range spec.BaseWeights {
				if slices.Contains(beforeUpload.BlobHashes, weight.SHA256) && !slices.Contains(cache.BlobHashes, weight.SHA256) {
					return false, nil
				}
			}
		}
		modern := h.workerVersion(current, nil) != ""
		preparing := h.prep.Preparing(current.ID)
		for key := range sources {
			if key.Kind == scheduler.AssetKindArtifact {
				continue
			}
			if !readySliceAsset(local, modern, preparing, cache, key) {
				return false, nil
			}
		}
		for _, ref := range spec.RefBlobs {
			if !readySliceAsset(local, modern, preparing, cache, scheduler.AssetKey{Kind: scheduler.AssetKindArtifact, ID: ref.SHA256}) {
				return false, nil
			}
		}
		return true, nil
	}
	index := indexWorkerCache(cache)
	// Local uploads skip cached inputs. If a probe withdrew one of those
	// entries during upload, the next pass must upload it before assignment.
	if current.Mode == domain.NodeModeLocal {
		if slices.Contains(beforeUpload.TreeHashes, spec.CodeTreeHash) && !index.trees[spec.CodeTreeHash] {
			return false, nil
		}
		var previous map[string]bool
		if len(spec.BaseWeights) > 0 {
			previous = hashSet(beforeUpload.BlobHashes)
		}
		for _, weight := range spec.BaseWeights {
			if previous[weight.SHA256] && !index.blobs[weight.SHA256] {
				return false, nil
			}
		}
	}
	ready := h.readyCacheAssets(current, index, sources)
	for key, ok := range ready {
		if !ok && key.Kind != scheduler.AssetKindArtifact {
			return false, nil
		}
	}
	// Path-backed references were resolved outside the lock. Only blob
	// references depend on the Worker's current artifact cache.
	for _, ref := range spec.RefBlobs {
		if !ready[scheduler.AssetKey{Kind: scheduler.AssetKindArtifact, ID: ref.SHA256}] {
			return false, nil
		}
	}
	return true, nil
}

func (h *Hub) buildDispatchSpec(ctx context.Context, run domain.Run, node domain.Node, q queuedDispatch, locations map[string][]domain.ArtifactLocation, nodes map[string]domain.Node) (transport.RunSpec, error) {
	exp, err := h.store.GetExperimentByID(ctx, run.ExperimentID)
	if err != nil {
		return transport.RunSpec{}, err
	}
	variantName := string(run.Scope)
	if run.VariantID != "" {
		v, err := h.store.GetVariantByID(ctx, run.VariantID)
		if err != nil {
			return transport.RunSpec{}, err
		}
		variantName = v.Name
	}

	if q.sources == nil {
		q.sources, err = h.runAssetSources(ctx, run, q.meta, q.deps)
		if err != nil {
			return transport.RunSpec{}, err
		}
	}
	if err := domain.ValidateDatasetNames(q.meta.Datasets); err != nil {
		return transport.RunSpec{}, err
	}
	if err := domain.ValidateEnvNames("dataset", slices.Collect(maps.Keys(run.DatasetManifests))); err != nil {
		return transport.RunSpec{}, err
	}
	var aliases []string
	for _, dep := range q.deps {
		if dep.Alias != "" && dep.ArtifactName != "" {
			aliases = append(aliases, dep.Alias)
		}
	}
	if err := domain.ValidateEnvNames("ref", aliases); err != nil {
		return transport.RunSpec{}, err
	}
	q.meta.Spec.Refs = make(map[string]string)
	q.meta.Spec.RefBlobs = nil
	var blobDeps []domain.RunDep
	var blobRuns []string
	for _, dep := range q.deps {
		if dep.Alias == "" || dep.ArtifactName == "" {
			continue
		}
		alias := strings.ToUpper(dep.Alias)
		if path := artifactRef(node, nodes, locations[dep.ArtifactSHA256]); path != "" {
			q.meta.Spec.Refs[alias] = path
			continue
		}
		blobDeps = append(blobDeps, dep)
		blobRuns = append(blobRuns, dep.DependsOnRunID)
	}
	artifacts, err := h.readUpstreamArtifacts(ctx, blobRuns)
	if err != nil {
		return transport.RunSpec{}, err
	}
	for _, dep := range blobDeps {
		alias := strings.ToUpper(dep.Alias)
		ref, err := artifacts.artifactBlobRef(dep)
		if err != nil {
			return transport.RunSpec{}, err
		}
		if q.meta.Spec.RefBlobs == nil {
			q.meta.Spec.RefBlobs = make(map[string]transport.BlobRef)
		}
		q.meta.Spec.RefBlobs[alias] = ref
	}
	if run.Scope == domain.RunScopePlan {
		q.meta.Spec.UpstreamManifestPath, err = h.writeUpstreamManifest(ctx, run, q.deps)
		if err != nil {
			return transport.RunSpec{}, err
		}
	}
	return makeRunSpec(run, exp.Name, variantName, node, q.meta, q.sources)
}

func (h *Hub) rebuildDispatchSpec(ctx context.Context, run domain.Run, node domain.Node) (transport.RunSpec, error) {
	meta, err := h.runMetadata(ctx, run, domain.Plan{})
	if err != nil {
		return transport.RunSpec{}, err
	}
	deps, err := h.store.ListRunDeps(ctx, run.ID)
	if err != nil {
		return transport.RunSpec{}, err
	}
	var shas []string
	for _, dep := range deps {
		if dep.ArtifactSHA256 != "" {
			shas = append(shas, dep.ArtifactSHA256)
		}
	}
	var locations map[string][]domain.ArtifactLocation
	if len(shas) > 0 {
		locations, err = h.store.ListArtifactLocationsBySHAs(ctx, shas)
		if err != nil {
			return transport.RunSpec{}, err
		}
	}
	nodes := make(map[string]domain.Node)
	if len(shas) != 0 && node.Mode == domain.NodeModeLocal {
		all, err := h.store.ListNodes(ctx, false)
		if err != nil {
			return transport.RunSpec{}, err
		}
		for _, n := range all {
			nodes[n.ID] = n
		}
	}
	return h.buildDispatchSpec(ctx, run, node, queuedDispatch{meta: meta, deps: deps}, locations, nodes)
}

func artifactRef(node domain.Node, nodes map[string]domain.Node, locations []domain.ArtifactLocation) string {
	var hubPath, sharedPath string
	for _, loc := range locations {
		if loc.State != domain.ArtifactLocationStatePresent {
			continue
		}
		if loc.LocationKind == domain.ArtifactLocationKindWorker && loc.NodeID == node.ID {
			return loc.AbsPath
		}
		if node.Mode != domain.NodeModeLocal {
			continue
		}
		info, err := os.Stat(loc.AbsPath)
		if err != nil || !info.Mode().IsRegular() {
			continue
		}
		if loc.LocationKind == domain.ArtifactLocationKindHub {
			hubPath = loc.AbsPath
		} else if nodes[loc.NodeID].Mode == domain.NodeModeLocal {
			sharedPath = loc.AbsPath
		}
	}
	if hubPath != "" {
		return hubPath
	}
	return sharedPath
}

func (h *Hub) writeUpstreamManifest(ctx context.Context, run domain.Run, deps []domain.RunDep) (string, error) {
	manifest, err := h.buildUpstreamManifest(ctx, run, deps)
	if err != nil {
		return "", err
	}
	return h.saveUpstreamManifest(run.ID, manifest)
}

func (h *Hub) saveUpstreamManifest(id string, manifest domain.UpstreamManifest) (string, error) {
	runsDir := filepath.Join(h.cfg.HubHome, "runs")
	dir := filepath.Join(runsDir, id)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return "", err
	}
	file, err := os.CreateTemp(dir, ".upstream-")
	if err != nil {
		return "", err
	}
	defer os.Remove(file.Name())
	if err := errors.Join(json.NewEncoder(file).Encode(manifest), file.Close()); err != nil {
		return "", err
	}
	path := filepath.Join(dir, "upstream_manifest.json")
	return path, os.Rename(file.Name(), path)
}

func (h *Hub) buildUpstreamManifest(ctx context.Context, run domain.Run, deps []domain.RunDep) (domain.UpstreamManifest, error) {
	manifest := domain.UpstreamManifest{
		PlanID: run.CreatedByPlanID, ExperimentID: run.ExperimentID, StepName: run.StepName,
		Entries: []domain.UpstreamManifestEntry{},
	}
	plan, err := h.store.GetPlanByID(ctx, run.CreatedByPlanID)
	if err != nil {
		return manifest, err
	}
	saved, err := decodeSavedPlanSpec(plan)
	if err != nil {
		return manifest, err
	}
	slots, err := h.store.ListPlanSlots(ctx, run.CreatedByPlanID)
	if err != nil {
		return manifest, err
	}
	slotDeps, err := h.store.ListPlanSlotDeps(ctx, run.CreatedByPlanID)
	if err != nil {
		return manifest, err
	}
	upstreamRuns := make(map[string]bool)
	for _, dep := range deps {
		upstreamRuns[dep.DependsOnRunID] = true
	}
	var target string
	for _, slot := range slots {
		if slot.StepName == run.StepName && slot.Scope == domain.PlanSlotScopePlan {
			target = slot.ID
			break
		}
	}
	upstreamSlots := make(map[string]bool)
	for _, dep := range slotDeps {
		if dep.SlotID == target {
			upstreamSlots[dep.DependsOnSlotID] = true
		}
	}

	var participating []domain.PlanSlot
	var ids []string
	for _, slot := range slots {
		if upstreamSlots[slot.ID] && upstreamRuns[slot.CurrentRunID] && slot.Status == domain.PlanSlotStatusSucceeded {
			participating = append(participating, slot)
			ids = append(ids, slot.CurrentRunID)
		}
	}
	runsByID, err := getRunsMap(ctx, h.store, ids, nil)
	if err != nil {
		return manifest, err
	}
	var variantIDs []string
	for _, up := range runsByID {
		if up.VariantID != "" {
			variantIDs = append(variantIDs, up.VariantID)
		}
	}
	var variants map[string]domain.Variant
	if len(variantIDs) > 0 {
		variants, err = h.store.GetVariantsByIDs(ctx, variantIDs)
		if err != nil {
			return manifest, err
		}
	}
	artifacts, err := h.readUpstreamArtifacts(ctx, ids)
	if err != nil {
		return manifest, err
	}
	runsDir := filepath.Join(h.cfg.HubHome, "runs")
	for _, slot := range participating {
		up, ok := runsByID[slot.CurrentRunID]
		if !ok {
			return manifest, fmt.Errorf("%w: upstream run %s", domain.ErrNotFound, slot.CurrentRunID)
		}
		entry := domain.UpstreamManifestEntry{
			SlotID: slot.ID, StepName: up.StepName, VariantID: up.VariantID, VariantRevision: up.VariantRevision,
			MatrixVars: up.MatrixVars, RunID: up.ID, Status: up.Status,
			HubRunDir: filepath.Join(runsDir, up.ID), ResultPaths: make(map[string]string),
		}
		if saved.HasArms() && slot.Scope == domain.PlanSlotScopeMatrix {
			arm, err := slotArm(saved.PlanSpec, slot)
			if err != nil {
				return manifest, err
			}
			entry.ArmName, entry.ArmVars = arm.Name, arm.Vars
			entry.MatrixVars, err = decodeMatrixKeyNumbers(slot.MatrixKey)
			if err != nil {
				return manifest, err
			}
		}
		if up.VariantID != "" {
			v, ok := variants[up.VariantID]
			if !ok {
				return manifest, fmt.Errorf("%w: variant %q", domain.ErrNotFound, up.VariantID)
			}
			entry.VariantName = v.Name
		}
		if err := h.collectManifestPaths(&entry, artifacts); err != nil {
			return manifest, err
		}
		manifest.Entries = append(manifest.Entries, entry)
	}

	return manifest, nil
}

func (h *Hub) addCollectedManifestPaths(ctx context.Context, entry *domain.UpstreamManifestEntry) error {
	artifacts, err := h.readUpstreamArtifacts(ctx, []string{entry.RunID})
	if err != nil {
		return err
	}
	return h.collectManifestPaths(entry, artifacts)
}

func (h *Hub) collectManifestPaths(entry *domain.UpstreamManifestEntry, artifacts upstreamArtifacts) error {
	root, err := os.OpenRoot(entry.HubRunDir)
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	if root != nil {
		defer root.Close()
	}
	blobsDir := filepath.Join(h.cfg.HubHome, "blobs")
	for _, art := range artifacts.byRun[entry.RunID] {
		locs := artifacts.locations[art.ID]
		var hadHubLoc bool
		var resultPath, resultName, blobPath string
		for _, loc := range locs {
			if loc.LocationKind != domain.ArtifactLocationKindHub {
				continue
			}
			hadHubLoc = true
			if loc.State != domain.ArtifactLocationStatePresent {
				continue
			}
			if rel, err := artifactRelativePath(entry.HubRunDir, loc.AbsPath); err == nil {
				if root != nil {
					info, err := root.Stat(rel)
					if err == nil && info.Mode().IsRegular() {
						resultPath, resultName = filepath.Join(entry.HubRunDir, rel), filepath.ToSlash(rel)
					}
				}
				continue
			}
			if rel, err := artifactRelativePath(blobsDir, loc.AbsPath); err == nil && rel == art.SHA256 {
				if cached, ok := h.blobs.Path(art.SHA256); ok {
					blobPath = cached
				}
				continue
			}
			return fmt.Errorf("%w: upstream run %s artifact %q has invalid hub path %q", domain.ErrInvalidArgument, entry.RunID, art.Name, loc.AbsPath)
		}
		if resultPath == "" {
			resultPath, resultName = blobPath, art.Name
		}
		if resultPath == "" && hadHubLoc {
			return fmt.Errorf("%w: upstream run %s collected artifact %q is missing on hub", domain.ErrNotFound, entry.RunID, art.Name)
		}
		if resultPath != "" {
			if resultName == "output.log" {
				entry.OutputLogPath = resultPath
			} else {
				entry.ResultPaths[strings.TrimPrefix(resultName, "out/")] = resultPath
			}
		}
	}
	return nil
}

func (h *Hub) placementSnapshots(ctx context.Context, locations map[string][]domain.ArtifactLocation, allSources map[scheduler.AssetKey]assetSource, fresh map[string]*workerConnection) (map[string]domain.Node, []scheduler.NodeSnapshot, error) {
	nodes, err := h.store.ListNodes(ctx, false)
	if err != nil {
		return nil, nil, err
	}
	nodesByID := make(map[string]domain.Node, len(nodes))
	snapshots := make([]scheduler.NodeSnapshot, 0, len(nodes))
	// Old ledgers may have registered the same live Worker under two SSH aliases.
	instances := make(map[string]int)
	for _, node := range nodes {
		nodesByID[node.ID] = node
		if domain.IsValidULID(node.InstanceID) {
			instances[node.InstanceID]++
		}
	}
	for _, node := range nodes {
		if node.Status != domain.NodeStatusOnline || instances[node.InstanceID] > 1 || (fresh != nil && fresh[node.ID] == nil) {
			continue
		}
		if err := h.schedulingError(ctx); err != nil {
			return nil, nil, err
		}
		snapshot, err := h.nodeSnapshot(ctx, node, nodesByID, locations, allSources)
		if err != nil {
			return nil, nil, err
		}
		snapshots = append(snapshots, snapshot)
	}
	return nodesByID, snapshots, nil
}

// Capacity uses all online probes, even when a poll pass only dispatches to
// freshly contacted workers. It never consults current reservations.
func capacitySnapshots(nodes []domain.Node) []scheduler.NodeSnapshot {
	instances := map[string]int{}
	for _, n := range nodes {
		if domain.IsValidULID(n.InstanceID) {
			instances[n.InstanceID]++
		}
	}
	var out []scheduler.NodeSnapshot
	for _, n := range nodes {
		if n.Status != domain.NodeStatusOnline || instances[n.InstanceID] > 1 {
			continue
		}
		var host transport.HostResources
		var gpus []transport.GPUInfo
		if len(n.Resources) > 0 && json.Unmarshal(n.Resources, &host) != nil || len(n.GPUs) > 0 && json.Unmarshal(n.GPUs, &gpus) != nil {
			continue
		}
		snapshot := scheduler.NodeSnapshot{Node: n, RAMAvailKnown: host.RAMAvailKnown, RAMAvailMiB: host.RAMAvailMiB}
		for _, gpu := range gpus {
			snapshot.GPUs = append(snapshot.GPUs, gpuSnapshot(gpu))
		}
		out = append(out, snapshot)
	}
	return out
}

func (h *Hub) capacityWarnings(ctx context.Context, runs []domain.Run) []string {
	var warnings []string
	var planIDs []string
	var queued []domain.Run
	for _, run := range runs {
		if run.Status != domain.RunStatusQueued {
			continue
		}
		queued = append(queued, run)
		if run.CreatedByPlanID != "" {
			planIDs = append(planIDs, run.CreatedByPlanID)
		}
	}
	if len(queued) == 0 {
		return nil
	}
	nodes, err := h.ListNodes(ctx)
	if err != nil {
		return nil
	}
	snapshots := capacitySnapshots(nodes)
	plans, err := h.store.GetPlansByIDs(ctx, planIDs)
	if err != nil {
		return nil
	}
	specs := make(planSpecs)
	for _, run := range queued {
		plan := plans[run.CreatedByPlanID]
		if run.CreatedByPlanID != "" && plan.Status != domain.PlanStatusActive {
			if active, err := h.hasActivePlanSlot(ctx, run.ID); err != nil || !active {
				continue
			}
		}
		meta, err := h.readRunMetadata(ctx, run, plan, specs, false)
		if err != nil {
			continue
		}
		q := scheduler.QueuedRun{Run: run, GPUsRequired: meta.GPUsRequired, GPUMemoryMiB: meta.GPUMemoryMiB, AllowedNodes: meta.AllowedNodes, LocalOnly: run.Scope == domain.RunScopePlan}
		if q.GPUMemoryMiB == 0 {
			q.GPUMemoryMiB = run.GPUMemoryMiB
		}
		if reason := q.CapacityReason(snapshots); reason != "" {
			warnings = append(warnings, fmt.Sprintf("run %s unschedulable: %s", run.ID, reason))
		}
	}
	return warnings
}

func (h *Hub) reportCapacity(ctx context.Context, queued []scheduler.QueuedRun, snapshots []scheduler.NodeSnapshot) error {
	h.capacityMu.Lock()
	defer h.capacityMu.Unlock()
	next := make(map[string]string)
	var result error
	for _, q := range queued {
		reason := q.CapacityReason(snapshots)
		if reason == "" {
			continue
		}
		if h.capacityReasons[q.Run.ID] != reason {
			payload, _ := json.Marshal(map[string]string{"reason": reason})
			if err := h.appendEvent(ctx, "run_unschedulable", q.Run, payload); err != nil {
				result = errors.Join(result, err)
				continue
			}
		}
		next[q.Run.ID] = reason
	}
	h.capacityReasons = next
	return result
}
