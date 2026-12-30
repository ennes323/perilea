package hub

import (
	"context"
	"errors"
	"fmt"
	"net/netip"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"

	"github.com/ennes323/perilea/internal/domain"
	"github.com/ennes323/perilea/internal/scheduler"
	"github.com/ennes323/perilea/internal/syncer"
	"github.com/ennes323/perilea/internal/transport"
)

func (h *Hub) registerNode(ctx context.Context, req transport.RegisterNodeRequest) (domain.Node, *transport.NodePreflight, error) {
	if strings.TrimSpace(req.Name) == "" || (req.Mode != domain.NodeModeEphemeral && strings.TrimSpace(req.WorkRoot) == "") {
		return domain.Node{}, nil, fmt.Errorf("%w: node name and work root are required", domain.ErrInvalidArgument)
	}
	node := domain.Node{Name: req.Name, Mode: req.Mode, WorkRoot: req.WorkRoot, SSHTarget: req.SSHTarget}
	var result nodeProbeResult
	var preflight *transport.NodePreflight
	switch {
	case node.Mode == domain.NodeModeLocal:
		var err error
		node.WorkRoot, err = filepath.Abs(node.WorkRoot)
		if err != nil {
			return domain.Node{}, nil, err
		}
	case node.Mode.IsRemote():
		if err := domain.ValidateSSHTarget(node.SSHTarget); err != nil {
			return domain.Node{}, nil, err
		}
		var err error
		if node.Mode == domain.NodeModeEphemeral {
			h.reconcileMu.Lock()
			if strings.TrimSpace(node.WorkRoot) == "" {
				if existing, lookupErr := h.store.GetNodeByName(ctx, node.Name); lookupErr == nil && existing.Mode == domain.NodeModeEphemeral {
					node.WorkRoot = existing.WorkRoot
				} else if lookupErr != nil && !errors.Is(lookupErr, domain.ErrNotFound) {
					h.reconcileMu.Unlock()
					return domain.Node{}, nil, lookupErr
				} else {
					node.WorkRoot = "/tmp/perilea-eph-" + strings.ToLower(domain.NewULID()[14:])
				}
			}
			if err := domain.ValidateEphemeralWorkRoot(node.WorkRoot); err != nil {
				h.reconcileMu.Unlock()
				return domain.Node{}, nil, err
			}
			err = h.checkNodeRegistrationLocked(ctx, node, false, "")
			if err == nil {
				h.setEphemeralOperation(node.Name, ephemeralBootstrapping)
				h.bootstrapping[node.Name] = node
			}
			// Bootstrap and preflight outside the lock. With the live instance ID,
			// checkNodeRegistrationLocked rechecks the reservation, mode, endpoint
			// changes with active runs, overlapping pending roots and aliases under
			// lock. Deferred cleanup also relocks to release the reservation.
			h.reconcileMu.Unlock()
			if err != nil {
				return domain.Node{}, nil, err
			}
			defer func() {
				h.reconcileMu.Lock()
				defer h.reconcileMu.Unlock()
				delete(h.bootstrapping, node.Name)
				h.setEphemeralOperation(node.Name, 0)
			}()
			result, preflight, err = h.bootstrapEphemeralNode(ctx, node)
		} else {
			if err := domain.ValidateRemoteWorkRoot(node.WorkRoot); err != nil {
				return domain.Node{}, nil, err
			}
			// Reject an endpoint change before dialing a different host. The
			// commit-time check also catches upgrades started during preflight.
			h.reconcileMu.RLock()
			if len(h.upgrading) > 0 {
				err = h.checkNodeRegistrationLocked(ctx, node, false, "")
			}
			h.reconcileMu.RUnlock()
			if err != nil {
				return domain.Node{}, nil, err
			}
			result, preflight, err = h.preflightNode(node)
		}
		if err != nil {
			return domain.Node{}, nil, err
		}
	default:
		return domain.Node{}, nil, fmt.Errorf("%w: worker mode %q is unsupported", domain.ErrInvalidArgument, node.Mode)
	}
	worker := result.worker
	defer func() {
		if worker != nil {
			_ = closeWorker(worker.WorkerRPC)
		}
	}()

	h.reconcileMu.Lock()
	defer h.reconcileMu.Unlock()
	if err := h.checkNodeRegistrationLocked(ctx, node, node.Mode == domain.NodeModeEphemeral, result.probe.NodeInstanceID); err != nil {
		return domain.Node{}, nil, err
	}
	current, err := h.store.GetNodeByName(ctx, node.Name)
	if err != nil && !errors.Is(err, domain.ErrNotFound) {
		return domain.Node{}, nil, err
	}
	changed := err == nil && !sameWorkerEndpoint(current, node)
	if err == nil && !changed {
		node.GPUs = current.GPUs
	}
	node, err = h.store.UpsertNode(ctx, node)
	if err != nil {
		return domain.Node{}, nil, err
	}
	h.resetProbe(node.ID)
	defer h.kick(node.ID)
	// Check the candidate against the previous floor before fencing every
	// probe already started for the old endpoint, including an A-B-A cycle.
	admit := preflight != nil && h.admitNodeProbeLocked(node, result, false)
	if changed {
		h.nodeProbeSeq[node.ID] = h.probeSeq.Load()
		delete(h.firstFailAt, node.ID)
	}
	if preflight == nil {
		updated, err := h.reconcileNodeLocked(ctx, node)
		if err != nil {
			updated.Warnings = append(updated.Warnings, fmt.Sprintf("initial reconciliation failed: %v", err))
		}
		return updated, nil, nil
	}
	// The node row exists. Finish applying the successful preflight even if the caller disconnects.
	finalCtx := context.WithoutCancel(ctx)
	if !admit && h.registry.current(node.ID).matches(node) {
		if node.Mode == domain.NodeModeEphemeral {
			err = h.ephemeralBootstrapEvent(finalCtx, node)
		}
		return node, preflight, err
	}
	active, old := h.registry.installRegistered(node, result.probe.NodeInstanceID, worker)
	if active == worker {
		worker = nil
	} else if active != nil {
		result.worker = active
		h.registry.setWorkerProbe(active, result.probeSeq, result.probe)
	}
	if old != nil {
		h.registry.retire(old)
	}
	if admit {
		result.node = node
		node, err = h.reconcileInlineProbeLocked(finalCtx, result)
	}
	if err == nil && node.Mode == domain.NodeModeEphemeral {
		err = h.ephemeralBootstrapEvent(finalCtx, node)
	}
	return node, preflight, err
}

// checkNodeRegistrationLocked requires h.reconcileMu.Lock.
// instanceID is the live Worker instance from a successful preflight, if any.
func (h *Hub) checkNodeRegistrationLocked(ctx context.Context, node domain.Node, bootstrapped bool, instanceID string) error {
	if op := h.ephemeralOperation(node.Name); op != 0 && !(bootstrapped && op == ephemeralBootstrapping) {
		return fmt.Errorf("%w: ephemeral operation in progress for node %s", domain.ErrConflict, node.Name)
	}
	existing, err := h.store.GetNodeByName(ctx, node.Name)
	switch {
	case errors.Is(err, domain.ErrNotFound):
	case err != nil:
		return err
	case h.upgrading[existing.ID] && !sameWorkerEndpoint(existing, node):
		return fmt.Errorf("%w: upgrade in progress for node %s", domain.ErrConflict, node.Name)
	case existing.Mode != node.Mode && (existing.Mode == domain.NodeModeEphemeral || node.Mode == domain.NodeModeEphemeral):
		return fmt.Errorf("%w: cannot change node %s mode between %s and %s; tear down or retire it first",
			domain.ErrConflict, node.Name, existing.Mode, node.Mode)
	case existing.Mode == domain.NodeModeEphemeral && !sameWorkerEndpoint(existing, node):
		return fmt.Errorf("%w: cannot change the worker endpoint for active ephemeral node %s; tear down first",
			domain.ErrConflict, node.Name)
	case !sameWorkerEndpoint(existing, node):
		if err := h.requireNoActiveNodeRuns(ctx, existing, "cannot change the worker endpoint for node %s with active runs"); err != nil {
			return err
		}
	}
	for name, pending := range h.bootstrapping {
		if name != node.Name && endpointsOverlap(node, pending) {
			return fmt.Errorf("%w: worker root overlaps node %s during bootstrap", domain.ErrConflict, name)
		}
	}
	alias, found, err := h.findEndpointAliasLocked(ctx, node, instanceID)
	if err != nil {
		return err
	}
	if found {
		return fmt.Errorf("%w: node %s would duplicate the worker endpoint of node %s; retire or tear down that node first",
			domain.ErrConflict, node.Name, alias.Name)
	}
	return nil
}

// findEndpointAliasLocked requires h.reconcileMu.Lock.
// An alias is another registered node that names the same Worker directory, a
// directory that contains or lies inside an ephemeral root, or the same live Worker instance. An empty
// instanceID skips the instance comparison.
func (h *Hub) findEndpointAliasLocked(ctx context.Context, node domain.Node, instanceID string) (domain.Node, bool, error) {
	nodes, err := h.store.ListNodes(ctx, false)
	if err != nil {
		return domain.Node{}, false, err
	}
	for _, other := range nodes {
		if other.Name == node.Name {
			continue
		}
		if endpointsOverlap(node, other) || (instanceID != "" && other.InstanceID == instanceID && (domain.IsValidULID(instanceID) || sameEndpointHost(node, other))) {
			return other, true, nil
		}
	}
	return domain.Node{}, false, nil
}

type endpointLocation struct{ host, root string }

// Normalize only for overlap comparisons. SSH aliases and connection
// identity retain the exact target supplied at registration.
func canonicalEndpointHost(target string) string {
	host := strings.TrimSuffix(strings.ToLower(target[strings.LastIndex(target, "@")+1:]), ".")
	if host == "localhost" {
		return ""
	}
	if addr, err := netip.ParseAddr(host); err == nil && addr.Is4() && addr.IsLoopback() {
		return ""
	}
	return host
}

// Local nodes and SSH targets on the Hub's own machine share one location space.
func workerEndpointLocation(node domain.Node) endpointLocation {
	host := ""
	if node.Mode.IsRemote() {
		host = canonicalEndpointHost(node.SSHTarget)
	}
	if host == "" {
		return endpointLocation{root: resolveLocalRoot(node.WorkRoot)}
	}
	return endpointLocation{host: host, root: node.WorkRoot}
}

// resolveLocalRoot resolves symlinks in the longest existing prefix, because a root can be created later.
func resolveLocalRoot(root string) string {
	root = filepath.Clean(root)
	tail := ""
	for dir := root; ; {
		if real, err := filepath.EvalSymlinks(dir); err == nil {
			return filepath.Join(real, tail)
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			return root
		}
		tail = filepath.Join(filepath.Base(dir), tail)
		dir = parent
	}
}

// A Worker generates a globally unique ULID at startup. Legacy opaque identifiers
// can be host-local, so only compare those on the same host.
func sameEndpointHost(a, b domain.Node) bool {
	return workerEndpointLocation(a).host == workerEndpointLocation(b).host
}

// Teardown removes the whole ephemeral root, so nested roots also overlap when either side is ephemeral.
func endpointsOverlap(a, b domain.Node) bool {
	la, lb := workerEndpointLocation(a), workerEndpointLocation(b)
	if la.host != lb.host {
		return false
	}
	if la.root == lb.root {
		return true
	}
	if a.Mode != domain.NodeModeEphemeral && b.Mode != domain.NodeModeEphemeral {
		return false
	}
	return strings.HasPrefix(la.root, strings.TrimSuffix(lb.root, "/")+"/") ||
		strings.HasPrefix(lb.root, strings.TrimSuffix(la.root, "/")+"/")
}

func (h *Hub) preflightNode(node domain.Node) (nodeProbeResult, *transport.NodePreflight, error) {
	ctx, cancel := context.WithTimeout(h.daemonCtx, h.cfg.PreflightTimeout)
	defer cancel()
	if _, err := h.cfg.SSHCheck(ctx, node); err != nil {
		return nodeProbeResult{}, nil, preflightError("ssh", err)
	}
	if err := ctx.Err(); err != nil {
		return nodeProbeResult{}, nil, preflightError("ssh", err)
	}
	worker, err := h.newWorkerConnection(node)
	if err != nil {
		return nodeProbeResult{}, nil, preflightError("worker-socket", err)
	}
	seq := h.probeSeq.Add(1)
	probe, err := worker.Probe(ctx)
	if err == nil {
		err = ctx.Err()
	}
	if err != nil {
		_ = closeWorker(worker.WorkerRPC)
		return nodeProbeResult{}, nil, preflightError("worker-socket", err)
	}
	return h.workerPreflight(node, worker, probe, seq)
}

func (h *Hub) workerPreflight(node domain.Node, worker *workerConnection, probe transport.WorkerProbe, seq uint64) (nodeProbeResult, *transport.NodePreflight, error) {
	probedAt := h.cfg.Clock()
	if probe.Version == "" {
		_ = closeWorker(worker.WorkerRPC)
		return nodeProbeResult{}, nil, preflightError("worker-version", errors.New("Worker did not report a version"))
	}
	if probe.Tools == nil || probe.Tools.RsyncVersion == "" {
		_ = closeWorker(worker.WorkerRPC)
		return nodeProbeResult{}, nil, preflightError("tools", errors.New("Worker did not report rsync"))
	}
	preflight := &transport.NodePreflight{
		WorkerVersion: probe.Version, WorkerInstanceID: probe.NodeInstanceID,
		RsyncVersion: probe.Tools.RsyncVersion, UVVersion: probe.Tools.UVVersion,
	}
	if preflight.UVVersion == "" {
		preflight.Warnings = append(preflight.Warnings, "Worker did not report uv")
	}
	if probe.Version != h.cfg.Version {
		preflight.Warnings = append(preflight.Warnings, fmt.Sprintf("Worker version %s differs from Hub version %s", probe.Version, h.cfg.Version))
	}
	h.registry.setWorkerProbe(worker, seq, probe)
	return nodeProbeResult{node: node, worker: worker, probe: probe, probedAt: probedAt, probeSeq: seq}, preflight, nil
}

func preflightError(stage string, err error) error {
	var sshErr *transport.SSHError
	if errors.As(err, &sshErr) && sshErr.Stage != "" {
		// ssh exits 255 when the connection fails. Another positive code is the remote script's own.
		scriptFailed := (stage == "upgrade" || stage == "bootstrap") && sshErr.Stage == "ssh" &&
			sshErr.ExitCode > 0 && sshErr.ExitCode != 255
		if !scriptFailed {
			stage = sshErr.Stage
		}
	}
	return fmt.Errorf("%w: preflight %s: %w", domain.ErrPrecondition, stage, err)
}

func (h *Hub) ManageNode(ctx context.Context, req transport.ManageNodeRequest) (transport.ManageNodeResponse, error) {
	var result transport.ManageNodeResponse
	switch req.Action {
	case transport.NodeActionList:
		nodes, err := h.ListNodes(ctx)
		return transport.ManageNodeResponse{Nodes: nodes}, err
	case transport.NodeActionRegister:
		node, preflight, err := h.registerNode(ctx, transport.RegisterNodeRequest{
			Name: req.Name, Mode: req.Mode, WorkRoot: req.WorkRoot, SSHTarget: req.SSHTarget,
		})
		if err != nil {
			return result, err
		}
		return transport.ManageNodeResponse{Node: &node, Preflight: preflight}, nil
	case transport.NodeActionTeardown:
		return h.teardownEphemeralNode(ctx, req)
	case transport.NodeActionUpgrade:
		return h.upgradePersistentNode(ctx, req)
	case transport.NodeActionUpdate:
		if req.Name == "" || req.MaxGPURuns == nil {
			return result, fmt.Errorf("%w: node name and max_gpu_runs are required", domain.ErrInvalidArgument)
		}
		h.reconcileMu.Lock()
		defer h.reconcileMu.Unlock()
		node, err := h.store.GetNodeByName(ctx, req.Name)
		if err != nil {
			return result, err
		}
		node, err = h.store.SetNodeMaxConcurrentGPURuns(ctx, node.ID, *req.MaxGPURuns)
		if err != nil {
			return result, err
		}
		h.kick(node.ID)
		return transport.ManageNodeResponse{Node: &node}, nil
	case transport.NodeActionDrain, transport.NodeActionUndrain, transport.NodeActionRetire:
	default:
		return result, fmt.Errorf("%w: unknown node action %q", domain.ErrInvalidArgument, req.Action)
	}
	if req.Name == "" {
		return result, fmt.Errorf("%w: node name is required", domain.ErrInvalidArgument)
	}

	h.reconcileMu.Lock()
	defer h.reconcileMu.Unlock()
	node, err := h.store.GetNodeByName(ctx, req.Name)
	if err != nil {
		return result, err
	}
	if req.Action == transport.NodeActionRetire && node.Mode == domain.NodeModeEphemeral {
		// Teardown refuses a root that another node shares. Retiring the ledger row never touches the remote root.
		_, shared, err := h.findEndpointAliasLocked(ctx, node, node.InstanceID)
		if err != nil {
			return result, err
		}
		if !shared {
			return result, fmt.Errorf("%w: ephemeral node %s must be removed with teardown", domain.ErrInvalidArgument, node.Name)
		}
	}
	if h.ephemeralOperation(node.Name) != 0 {
		return result, fmt.Errorf("%w: ephemeral operation in progress for node %s", domain.ErrConflict, node.Name)
	}
	h.resetProbe(node.ID)
	switch req.Action {
	case transport.NodeActionDrain:
		err = h.store.SetNodeStatus(ctx, node.ID, domain.NodeStatusDraining)
		node.Status = domain.NodeStatusDraining
	case transport.NodeActionUndrain:
		if node.Status == domain.NodeStatusDraining {
			if err := h.store.SetNodeStatus(ctx, node.ID, domain.NodeStatusOffline); err != nil {
				return result, err
			}
			node.Status = domain.NodeStatusOffline
		}
		node, err = h.reconcileNodeLocked(ctx, node)
		h.kick(node.ID)
	case transport.NodeActionRetire:
		if h.upgrading[node.ID] {
			return result, fmt.Errorf("%w: upgrade in progress for node %s", domain.ErrConflict, node.Name)
		}
		if err := h.requireNoActiveNodeRuns(ctx, node, "node %s has active runs"); err != nil {
			return result, err
		}
		now := h.cfg.Clock().UTC()
		if err := h.store.RetireNode(ctx, node.ID, now); err != nil {
			return result, err
		}
		node.Status, node.RetiredAt = domain.NodeStatusRetired, &now
		worker := h.registry.current(node.ID)
		h.dropWorker(node, worker)
		h.forgetRetiredNodeLocked(node.ID)
	}
	if err != nil {
		return result, err
	}
	return transport.ManageNodeResponse{Node: &node}, nil
}

// Called only after durable retirement, never for a transient disconnect
// or a replacement connection. Admitted bulk users still own their client.
func (h *Hub) forgetRetiredNodeLocked(id string) {
	delete(h.firstFailAt, id)
	delete(h.nodeProbeSeq, id)
	h.probeMu.Lock()
	delete(h.probeAfter, id)
	delete(h.probeTargets, id)
	h.probeMu.Unlock()
	h.registry.mu.Lock()
	delete(h.registry.versionSkews, id)
	h.registry.mu.Unlock()
	h.prep.retireNode(id)
}

func (h *Hub) SyncNode(ctx context.Context, req transport.SyncNodeRequest) (transport.SyncNodeResponse, error) {
	var response transport.SyncNodeResponse
	exp, err := h.currentExperiment(ctx, req.ExperimentName)
	if err != nil {
		return response, err
	}
	var nodes []domain.Node
	if len(req.NodeNames) == 0 {
		nodes, err = h.ListNodes(ctx)
		if err != nil {
			return response, err
		}
	} else {
		seen := make(map[string]bool)
		for _, name := range req.NodeNames {
			if seen[name] {
				continue
			}
			node, err := h.store.GetNodeByName(ctx, name)
			if err != nil {
				return response, err
			}
			seen[name] = true
			nodes = append(nodes, node)
		}
	}
	response.ExperimentName = exp.DisplayName()
	response.Results = make([]transport.NodeSyncResult, len(nodes))
	if len(nodes) == 0 {
		return response, nil
	}

	var localManifests map[string]syncer.Manifest
	if slices.ContainsFunc(nodes, func(node domain.Node) bool { return node.Mode == domain.NodeModeLocal }) {
		localManifests = make(map[string]syncer.Manifest)
	}
	inputs, releaseWeights, err := h.resolveInputs(ctx, exp.Config, false, localManifests)
	if err != nil {
		return response, err
	}
	defer releaseWeights()
	envs := make(map[scheduler.AssetKey]assetSource)
	envStatus := "not_configured"
	if spec := exp.Config.EnvSpec; spec != nil && spec.ProjectPath != "" {
		variants, err := h.store.ListVariants(ctx, exp.ID, false)
		if err != nil {
			return response, err
		}
		if len(variants) == 0 {
			envStatus = transport.EnvStatusAwaitingVariant
			inputs.Warnings = append(inputs.Warnings, "no active variants to warm the uv environment")
		}
		for _, variant := range variants {
			src := envSource{tree: variant.CodeTreeHash, spec: *spec}
			key, _ := h.envAssetKey(ctx, src)
			envs[key] = assetSource{env: src}
		}
	}

	var localWarnings []string
	if localManifests != nil {
		for _, spec := range exp.Config.Datasets {
			binding := syncer.BindResult{Path: inputs.DataDirs[spec.Name]}
			manifest := localManifests[spec.Name]
			warnings, err := h.scanDatasetMeta(ctx, spec, exp.RepoPath, binding, manifest)
			if err != nil {
				return response, err
			}
			localWarnings = append(localWarnings, warnings...)
		}
	}
	var group sync.WaitGroup
	next := make(chan int)
	for range min(4, len(nodes)) {
		group.Go(func() {
			for i := range next {
				node := nodes[i]
				result := transport.NodeSyncResult{
					NodeID: node.ID, NodeName: node.Name, EnvStatus: envStatus,
					DatasetManifests: inputs.DatasetManifests, Warnings: slices.Clone(inputs.Warnings),
				}
				if node.Mode == domain.NodeModeLocal {
					result.Warnings = append(result.Warnings, localWarnings...)
				}
				if err := h.syncNode(ctx, exp, node, inputs, envs, &result); err != nil {
					result.Error = err.Error()
				} else {
					result.OK = true
				}
				response.Results[i] = result
			}
		})
	}
	for i := range nodes {
		next <- i
	}
	close(next)
	group.Wait()
	return response, ctx.Err()
}

func (h *Hub) syncNode(ctx context.Context, exp domain.Experiment, node domain.Node, inputs domain.RunInputs, envs map[scheduler.AssetKey]assetSource, result *transport.NodeSyncResult) error {
	spec := exp.Config.EnvSpec
	interpreterMode := spec != nil && spec.ProjectPath == "" && spec.Python != ""
	if interpreterMode && node.Mode != domain.NodeModeLocal {
		result.EnvStatus = "unverified"
		result.Warnings = append(result.Warnings, "remote interpreter preflight is not verified during sync")
	}
	h.resetProbe(node.ID)
	poll := h.probeNode(ctx, node)
	if poll.err != nil {
		h.registry.evictUnlessNewer(node, poll.worker, false, poll.probeSeq)
		if interpreterMode || len(envs) != 0 {
			result.EnvStatus = "error"
		}
		for _, spec := range exp.Config.Datasets {
			dataset := transport.DatasetSyncResult{Name: spec.Name, ManifestHash: inputs.DatasetManifests[spec.Name], Status: "bound"}
			if node.Mode.IsRemote() {
				dataset.Status, dataset.Error = "error", poll.err.Error()
			}
			result.Datasets = append(result.Datasets, dataset)
		}
		return fmt.Errorf("probe worker: %w", poll.err)
	}
	h.reconcileMu.Lock()
	if h.admitNodeProbeLocked(node, poll, false) {
		h.emitProbeSkewLocked(ctx, poll)
	}
	h.reconcileMu.Unlock()

	var syncErr error
	if interpreterMode && node.Mode == domain.NodeModeLocal {
		python := spec.Python
		if python[0] >= '0' && python[0] <= '9' {
			python = "python" + python
		}
		if _, err := exec.LookPath(python); err != nil {
			result.EnvStatus = "error"
			syncErr = fmt.Errorf("find Python %q: %w", python, err)
		} else {
			result.EnvStatus = "ok"
		}
	}
	var group sync.WaitGroup
	var envErr, datasetErr, weightErr error
	group.Go(func() {
		for _, key := range orderedAssetKeys(envs) {
			status := "ready"
			if poll.probe.Version == "" || !slices.Contains(poll.probe.Cache.EnvHashes, key.ID) {
				built, err := h.prep.Ensure(ctx, node, key, envs[key])
				status = built.Status
				if err != nil {
					status = "error"
					envErr = errors.Join(envErr, fmt.Errorf("prepare env %s: %w", key.ID, err))
				}
			}
			if status == "error" || result.EnvStatus == "not_configured" || (status == "built" && result.EnvStatus == "ready") {
				result.EnvStatus = status
			}
			if status != "error" && !strings.HasPrefix(key.ID, "env_files-") {
				result.EnvHashes = append(result.EnvHashes, key.ID)
			}
		}
		if len(result.EnvHashes) != 0 {
			result.EnvHash = result.EnvHashes[0]
		}
	})
	group.Go(func() {
		for _, spec := range exp.Config.Datasets {
			dataset := transport.DatasetSyncResult{Name: spec.Name, ManifestHash: inputs.DatasetManifests[spec.Name], Status: "bound"}
			if node.Mode.IsRemote() {
				key := datasetAssetKey(dataset.Name, dataset.ManifestHash)
				synced, err := h.prep.Ensure(ctx, node, key, assetSource{dataset: spec, repoPath: exp.RepoPath})
				dataset.Status, dataset.LinkDest = synced.Status, synced.LinkDest
				dataset.FilesTransferred, dataset.BytesTransferred = synced.FilesTransferred, synced.BytesTransferred
				result.Warnings = append(result.Warnings, synced.Warnings...)
				if err != nil {
					dataset.Status, dataset.Error = "error", err.Error()
					datasetErr = errors.Join(datasetErr, fmt.Errorf("sync dataset %s: %w", spec.Name, err))
				}
			}
			result.Datasets = append(result.Datasets, dataset)
		}
	})
	group.Go(func() {
		present := make(map[string]bool)
		for _, hash := range poll.probe.Cache.BlobHashes {
			present[hash] = true
		}
		for _, weight := range baseWeightRefs(domain.Run{BaseWeightsSHA256: inputs.BaseWeightsSHA256}) {
			if present[weight.SHA256] {
				continue
			}
			present[weight.SHA256] = true
			if err := h.ensureBaseWeight(ctx, poll.worker, node, weight.SHA256, true, true); err != nil {
				weightErr = errors.Join(weightErr, fmt.Errorf("sync base weight %s: %w", weight.Name, err))
			} else {
				result.BaseWeightsSynced++
			}
		}
	})
	group.Wait()
	return errors.Join(syncErr, envErr, datasetErr, weightErr)
}

// Local queued dispatch also checks uploaded under uploadMu. Keep that check
// and publication serialized with sync until a probe sees the new blob.
func (h *Hub) ensureBaseWeight(ctx context.Context, worker *workerConnection, node domain.Node, hash string, explicitSync, resetBackoff bool) error {
	key := scheduler.AssetKey{Kind: scheduler.AssetKindBlob, ID: hash}
	if node.Mode == domain.NodeModeLocal {
		worker.uploadMu.Lock()
		defer worker.uploadMu.Unlock()
		if slices.Contains(h.registry.cache(worker).BlobHashes, hash) {
			return nil
		}
		if worker.uploaded[hash] {
			if !explicitSync {
				return nil
			}
			// Sync's initial probe missed a previously uploaded weight. It
			// either raced the upload or the Worker evicted the blob.
			fresh := h.probeNode(ctx, node)
			if fresh.err != nil {
				h.registry.evictUnlessNewer(node, fresh.worker, false, fresh.probeSeq)
				return fresh.err
			}
			if slices.Contains(fresh.probe.Cache.BlobHashes, hash) {
				return nil
			}
			delete(worker.uploaded, hash)
		}
	}
	var err error
	if resetBackoff {
		_, err = h.prep.Ensure(ctx, node, key, assetSource{})
	} else {
		_, err = h.prep.EnsureAutomatic(ctx, node, key, assetSource{})
	}
	if err != nil {
		return err
	}
	if node.Mode == domain.NodeModeLocal {
		if worker.uploaded == nil {
			worker.uploaded = make(map[string]bool)
		}
		worker.uploaded[hash] = true
	}
	return nil
}
