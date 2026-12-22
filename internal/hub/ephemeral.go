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
	"strings"
	"time"

	"github.com/ennes323/perilea/internal/domain"
	"github.com/ennes323/perilea/internal/store"
	"github.com/ennes323/perilea/internal/syncer"
	"github.com/ennes323/perilea/internal/transport"
)

type ephemeralOperation uint8

const (
	ephemeralBootstrapping ephemeralOperation = iota + 1
	ephemeralPulling
	ephemeralCleaning
)

func (h *Hub) ephemeralOperation(name string) ephemeralOperation {
	return h.registry.ephemeralOperation(name)
}

func (h *Hub) setEphemeralOperation(name string, op ephemeralOperation) {
	h.registry.setEphemeralOperation(name, op)
}

func (h *Hub) bootstrapEphemeralNode(ctx context.Context, node domain.Node) (nodeProbeResult, *transport.NodePreflight, error) {
	bootCtx, cancel := context.WithTimeout(ctx, h.cfg.PreflightTimeout)
	defer cancel()
	stop := context.AfterFunc(h.daemonCtx, cancel)
	defer stop()
	if err := h.cfg.EphemeralBootstrap(bootCtx, node); err != nil {
		return nodeProbeResult{}, nil, preflightError("bootstrap", err)
	}
	worker, err := h.newWorkerConnection(node)
	if err != nil {
		return nodeProbeResult{}, nil, preflightError("worker-socket", err)
	}
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()
	for {
		probe, err := worker.Probe(bootCtx)
		if err == nil && bootCtx.Err() == nil {
			return h.workerPreflight(node, worker, probe)
		}
		var sshErr *transport.SSHError
		if transport.IsResponseError(err) || (errors.As(err, &sshErr) && sshErr.Stage == "remote-binary") {
			_ = closeWorker(worker.WorkerRPC)
			return nodeProbeResult{}, nil, preflightError("worker-socket", err)
		}
		select {
		case <-bootCtx.Done():
			_ = closeWorker(worker.WorkerRPC)
			return nodeProbeResult{}, nil, preflightError("worker-socket", errors.Join(bootCtx.Err(), err))
		case <-ticker.C:
		}
	}
}

func (h *Hub) requireNoActiveNodeRuns(ctx context.Context, node domain.Node, message string) error {
	active, err := h.store.ListActiveRunsByNode(ctx, node.ID)
	if err != nil {
		return err
	}
	if len(active) > 0 {
		return fmt.Errorf("%w: %s", domain.ErrConflict, fmt.Sprintf(message, node.Name))
	}
	return nil
}

func (h *Hub) ephemeralBootstrapEvent(ctx context.Context, node domain.Node) error {
	payload, err := json.Marshal(map[string]string{"node_id": node.ID, "name": node.Name, "work_root": node.WorkRoot})
	if err != nil {
		return err
	}
	return h.appendEvent(ctx, "node_ephemeral_bootstrapped", domain.Run{}, payload)
}

type teardownSnapshot struct {
	node     domain.Node
	records  []store.NodeArtifactRecord
	results  map[string][]string
	verified map[string]blobVersion
}

// snapshotEphemeralTeardownLocked requires h.reconcileMu.Lock.
func (h *Hub) snapshotEphemeralTeardownLocked(ctx context.Context, name string) (teardownSnapshot, error) {
	node, err := h.store.GetNodeByName(ctx, name)
	if err != nil {
		return teardownSnapshot{}, err
	}
	if node.Mode != domain.NodeModeEphemeral {
		return teardownSnapshot{}, fmt.Errorf("%w: node %s is not ephemeral", domain.ErrInvalidArgument, node.Name)
	}
	if h.ephemeralOperation(node.Name) != 0 {
		return teardownSnapshot{}, fmt.Errorf("%w: ephemeral operation in progress for node %s", domain.ErrConflict, node.Name)
	}
	// An alias registered before registration rejected duplicates must not lead teardown to remove another node's root.
	alias, shared, err := h.findEndpointAliasLocked(ctx, node, node.InstanceID)
	if err != nil {
		return teardownSnapshot{}, err
	}
	if shared {
		return teardownSnapshot{}, fmt.Errorf("%w: ephemeral node %s shares its worker endpoint with node %s; retire the duplicate before teardown",
			domain.ErrConflict, node.Name, alias.Name)
	}
	if err := h.store.SetNodeStatus(ctx, node.ID, domain.NodeStatusDraining); err != nil {
		return teardownSnapshot{}, err
	}
	node.Status = domain.NodeStatusDraining
	if err := h.requireNoActiveNodeRuns(ctx, node, "node %s has active runs"); err != nil {
		return teardownSnapshot{}, err
	}
	records, err := h.store.ListNodeArtifacts(ctx, node.ID)
	if err != nil {
		return teardownSnapshot{}, err
	}
	runs, err := h.store.ListRunsFiltered(ctx, store.RunFilter{NodeID: node.ID, IncludeScratch: true, IncludeSuperseded: true})
	if err != nil {
		return teardownSnapshot{}, err
	}
	results := make(map[string][]string)
	for _, run := range runs {
		if run.Status != domain.RunStatusSucceeded {
			continue
		}
		meta, err := h.runMetadata(ctx, run, domain.Plan{})
		if err != nil {
			return teardownSnapshot{}, err
		}
		paths := meta.Spec.ResultFiles
		if len(paths) == 0 {
			paths = syncer.DefaultResultFiles
		}
		results[run.ID] = paths
	}
	h.setEphemeralOperation(node.Name, ephemeralPulling)
	return teardownSnapshot{node: node, records: records, results: results, verified: make(map[string]blobVersion)}, nil
}

func (h *Hub) teardownEphemeralNode(ctx context.Context, req transport.ManageNodeRequest) (transport.ManageNodeResponse, error) {
	policy := req.ArtifactPolicy.Effective()
	if strings.TrimSpace(req.Name) == "" || !policy.Valid() {
		return transport.ManageNodeResponse{}, fmt.Errorf("%w: node name and valid artifact policy are required", domain.ErrInvalidArgument)
	}
	h.reconcileMu.Lock()
	snapshot, err := h.snapshotEphemeralTeardownLocked(ctx, req.Name)
	// Collect outputs and download and verify blobs outside the lock. Before fencing
	// cleanup, recheckTeardownArtifactsLocked checks active runs, required artifacts,
	// locations and file versions against the current ledger and filesystem.
	h.reconcileMu.Unlock()
	if err != nil {
		return transport.ManageNodeResponse{}, err
	}
	node := snapshot.node
	defer h.setEphemeralOperation(node.Name, 0)
	report := transport.NodeTeardownReport{Policy: policy}
	response := transport.ManageNodeResponse{Node: &node, Teardown: &report}
	finalCtx := context.WithoutCancel(ctx)

	pullCtx, cancel := context.WithTimeout(ctx, h.cfg.CollectTimeout)
	stop := context.AfterFunc(h.daemonCtx, cancel)
	h.collectTeardownOutputs(pullCtx, finalCtx, snapshot, &report)
	pullErr := pullCtx.Err()
	stop()
	cancel()
	if len(report.FailedArtifacts) != 0 {
		return response, h.deferEphemeralTeardown(finalCtx, node, &report, "artifact_retrieval",
			fmt.Errorf("failed to retrieve %d artifact(s)", len(report.FailedArtifacts)))
	}
	if pullErr != nil {
		return response, h.deferEphemeralTeardown(finalCtx, node, &report, "artifact_retrieval", pullErr)
	}

	h.reconcileMu.Lock()
	err = h.recheckTeardownArtifactsLocked(ctx, snapshot, &report)
	if err != nil {
		h.reconcileMu.Unlock()
		return response, h.deferEphemeralTeardown(finalCtx, node, &report, "artifact_retrieval", err)
	}
	// Fence new connections before evicting the existing one.
	worker := h.registry.FenceAndEvict(node)
	// Close the old worker and tear down remotely outside the lock. The cleaning
	// reservation and eviction prevent reuse. After relocking, mark locations
	// deleted and retire the reserved node ID without another identity lookup.
	h.reconcileMu.Unlock()
	if worker != nil {
		_ = closeWorker(worker.WorkerRPC)
	}
	teardownCtx, cancel := context.WithTimeout(h.daemonCtx, h.cfg.PreflightTimeout)
	err = h.cfg.EphemeralTeardown(teardownCtx, node)
	if err == nil {
		err = teardownCtx.Err()
	}
	cancel()
	if err != nil {
		return response, h.deferEphemeralTeardown(finalCtx, node, &report, "remote_cleanup", err)
	}
	report.RemoteCleaned = true

	h.reconcileMu.Lock()
	defer h.reconcileMu.Unlock()
	if _, err := h.store.MarkNodeWorkerLocationsDeleted(finalCtx, node.ID); err != nil {
		return response, err
	}
	now := h.cfg.Clock().UTC()
	if err := h.store.RetireNode(finalCtx, node.ID, now); err != nil {
		return response, err
	}
	node.Status, node.RetiredAt = domain.NodeStatusRetired, &now
	return response, h.ephemeralTeardownEvent(finalCtx, "node_teardown_completed", node, &report)
}

// recheckTeardownArtifactsLocked requires h.reconcileMu.Lock.
// May temporarily release and reacquire h.reconcileMu during I/O.
// Pinning and dependency updates can occur while files are streaming.
func (h *Hub) recheckTeardownArtifactsLocked(ctx context.Context, snapshot teardownSnapshot, report *transport.NodeTeardownReport) error {
	verified := make(map[string]transport.TeardownArtifactResult)
	for _, entry := range slices.Concat(report.SkippedArtifacts, report.PulledArtifacts) {
		if entry.ArtifactID != "" && entry.HubPath != "" {
			verified[entry.ArtifactID] = entry
		}
	}
	// Repeat all ledger checks if a changed file makes us release the lock.
	for {
		if err := h.requireNoActiveNodeRuns(ctx, snapshot.node, "node %s has active runs"); err != nil {
			return err
		}
		records, err := h.store.ListNodeArtifacts(ctx, snapshot.node.ID)
		if err != nil {
			return err
		}
		var failed []transport.TeardownArtifactResult
		retry := false
		for _, rec := range records {
			if !requiredTeardownArtifact(snapshot, report.Policy, rec) {
				continue
			}
			entry := teardownArtifactResult(rec)
			saved := verified[entry.ArtifactID]
			if saved.SHA256 == entry.SHA256 && saved.SizeBytes == entry.SizeBytes && slices.ContainsFunc(rec.Locations, func(loc domain.ArtifactLocation) bool {
				return loc.LocationKind == domain.ArtifactLocationKindHub && loc.State == domain.ArtifactLocationStatePresent && loc.AbsPath == saved.HubPath
			}) {
				if snapshot.verified[entry.ArtifactID].matches(saved.HubPath) {
					continue
				}
				// Rehash outside the lock. On success, save the version under lock and
				// restart the active-run and required-artifact checks, including digest,
				// size, location and file version.
				h.reconcileMu.Unlock()
				version, ok := validTeardownBlob(saved.HubPath, rec.Artifact)
				h.reconcileMu.Lock()
				if ok {
					snapshot.verified[entry.ArtifactID] = version
					retry = true
					break
				}
			}
			entry.Reason = "artifact requires a verified Hub copy after the ledger changed during retrieval"
			failed = append(failed, entry)
		}
		if retry {
			continue
		}
		if len(failed) > 0 {
			report.FailedArtifacts = append(report.FailedArtifacts, failed...)
			return fmt.Errorf("failed to retrieve %d artifact(s)", len(failed))
		}
		return nil
	}
}

func (h *Hub) deferEphemeralTeardown(ctx context.Context, node domain.Node, report *transport.NodeTeardownReport, stage string, cause error) error {
	report.Deferred, report.DeferredStage, report.Error = true, stage, cause.Error()
	err := fmt.Errorf("%w: teardown deferred at %s for node %s: %w", domain.ErrPrecondition, stage, node.Name, cause)
	return errors.Join(err, h.ephemeralTeardownEvent(ctx, "node_teardown_deferred", node, report))
}

func (h *Hub) ephemeralTeardownEvent(ctx context.Context, event string, node domain.Node, report *transport.NodeTeardownReport) error {
	payload, err := json.Marshal(struct {
		NodeID   string                        `json:"node_id"`
		NodeName string                        `json:"node_name"`
		Report   *transport.NodeTeardownReport `json:"report"`
	}{node.ID, node.Name, report})
	if err != nil {
		return err
	}
	return h.appendEvent(ctx, event, domain.Run{}, payload)
}

func (h *Hub) collectTeardownOutputs(ctx, finalCtx context.Context, snapshot teardownSnapshot, report *transport.NodeTeardownReport) {
	hubRoot, err := os.OpenRoot(h.cfg.HubHome)
	if err != nil {
		report.FailedArtifacts = append(report.FailedArtifacts, transport.TeardownArtifactResult{Reason: err.Error()})
		return
	}
	defer hubRoot.Close()

	logs := make(map[string]domain.Artifact)
	for _, rec := range snapshot.records {
		if _, succeeded := snapshot.results[rec.Run.ID]; succeeded &&
			ephemeralRunOutput(snapshot.node, rec, "output.log") {
			logs[rec.Run.ID] = rec.Artifact
		}
	}
	runIDs := slices.Sorted(maps.Keys(snapshot.results))
	logResults := make([]transport.TeardownArtifactResult, len(runIDs))
	parallelFor(len(runIDs), func(i int) {
		runID := runIDs[i]
		log := filepath.Join("runs", runID, "output.log")
		if info, err := hubRoot.Stat(log); err == nil && info.Mode().IsRegular() {
			return
		}
		entry := transport.TeardownArtifactResult{RunID: runID, Name: "output.log"}
		var expected *domain.Artifact
		if artifact, ok := logs[runID]; ok {
			expected = &artifact
			entry.ArtifactID, entry.SHA256, entry.SizeBytes = artifact.ID, artifact.SHA256, artifact.SizeBytes
		}
		file, err := h.stageFile(ctx, hubRoot, snapshot.node, runID, "output.log", filepath.ToSlash(log), expected)
		if err == nil {
			err = hubRoot.Rename(file.temp, file.name)
			if err != nil {
				_ = hubRoot.Remove(file.temp)
			}
		}
		if err == nil {
			entry.HubPath, entry.SHA256, entry.SizeBytes = filepath.Join(h.cfg.HubHome, log), file.sha256, file.size
		} else {
			entry.Reason = err.Error()
		}
		logResults[i] = entry
	})
	for _, entry := range logResults {
		if entry.Reason != "" {
			report.FailedArtifacts = append(report.FailedArtifacts, entry)
		} else if entry.HubPath != "" {
			report.PulledArtifacts = append(report.PulledArtifacts, entry)
		}
	}
	type retrieval struct {
		entry   transport.TeardownArtifactResult
		version blobVersion
		err     error
	}
	results := make([]retrieval, len(snapshot.records))
	parallelFor(len(results), func(i int) {
		rec := snapshot.records[i]
		entry := teardownArtifactResult(rec)
		artifact := rec.Artifact
		artifact.Locations = rec.Locations
		present, version, stale := h.presentHubArtifact(hubRoot, artifact)
		var err error
		switch {
		case present != "":
			entry.HubPath, entry.Reason = present, "already_on_hub"
		case !requiredTeardownArtifact(snapshot, report.Policy, rec):
			entry.Reason = "excluded_by_policy"
		default:
			entry.HubPath, version, err = h.pullHubArtifact(ctx, finalCtx, snapshot.node, artifact)
		}
		if err == nil && entry.HubPath != "" {
			err = h.clearStaleHubLocations(finalCtx, stale, entry.HubPath)
		}
		results[i] = retrieval{entry, version, err}
	})
	for _, r := range results {
		entry := r.entry
		if r.err != nil {
			entry.Reason = r.err.Error()
			report.FailedArtifacts = append(report.FailedArtifacts, entry)
			continue
		}
		if entry.HubPath != "" {
			snapshot.verified[entry.ArtifactID] = r.version
		}
		if entry.Reason != "" {
			report.SkippedArtifacts = append(report.SkippedArtifacts, entry)
		} else {
			report.PulledArtifacts = append(report.PulledArtifacts, entry)
		}
	}
}

func teardownArtifactResult(rec store.NodeArtifactRecord) transport.TeardownArtifactResult {
	return transport.TeardownArtifactResult{
		RunID: rec.Run.ID, ArtifactID: rec.Artifact.ID, Name: rec.Artifact.Name,
		SHA256: rec.Artifact.SHA256, SizeBytes: rec.Artifact.SizeBytes,
	}
}

func requiredTeardownArtifact(snapshot teardownSnapshot, policy domain.ArtifactPullPolicy, rec store.NodeArtifactRecord) bool {
	return policy.MatchesArtifact(rec.Artifact.Name, rec.Artifact.Pinned) ||
		rec.ReferencedByActiveDownstream || isCoreRunOutput(snapshot.node, rec, snapshot.results[rec.Run.ID])
}

func isCoreRunOutput(node domain.Node, rec store.NodeArtifactRecord, resultPaths []string) bool {
	if rec.Run.Status != domain.RunStatusSucceeded {
		return false
	}
	if ephemeralRunOutput(node, rec, "output.log") {
		return true
	}
	for _, result := range resultPaths {
		if ephemeralRunOutput(node, rec, "out/"+result) {
			return true
		}
	}
	return false
}

func ephemeralRunOutput(node domain.Node, rec store.NodeArtifactRecord, remote string) bool {
	runRoot := filepath.Join(node.WorkRoot, "runs", rec.Run.ID)
	return slices.ContainsFunc(rec.Locations, func(loc domain.ArtifactLocation) bool {
		return loc.LocationKind == domain.ArtifactLocationKindWorker && loc.NodeID == node.ID &&
			loc.AbsPath == filepath.Join(runRoot, filepath.FromSlash(remote))
	})
}
