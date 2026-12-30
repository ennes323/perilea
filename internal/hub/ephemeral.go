package hub

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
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
		seq := h.probeSeq.Add(1)
		probe, err := worker.Probe(bootCtx)
		if err == nil && bootCtx.Err() == nil {
			return h.workerPreflight(node, worker, probe, seq)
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
	active, err := h.store.ListNodeReservations(ctx, node.ID)
	if err != nil {
		return err
	}
	for _, run := range active {
		if run.Status == domain.RunStatusLost {
			return fmt.Errorf("%w: node %s is reserved by lost run %s (GPUs %v); wait for exit or explicitly force_release", domain.ErrConflict, node.Name, run.ID, run.GPUIDs)
		}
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

// Each verified copy is keyed by artifact ID, independent of how the
// transfer was reported. A materialized log is a second file to protect.
type verifiedTeardownArtifact struct {
	hubPath, sha256 string
	size            int64
	blob            blobVersion
	logPath         string
	log             blobVersion
}

type teardownSnapshot struct {
	node     domain.Node
	records  []store.NodeArtifactRecord
	results  map[string][]string
	logRuns  []string
	verified map[string]verifiedTeardownArtifact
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
	records, err := h.store.ListNodeArtifactSummaries(ctx, node.ID)
	if err != nil {
		return teardownSnapshot{}, err
	}
	runs, err := h.store.ListRunsFiltered(ctx, store.RunFilter{NodeID: node.ID, IncludeScratch: true, IncludeSuperseded: true})
	if err != nil {
		return teardownSnapshot{}, err
	}
	snapshot := teardownSnapshot{node: node, records: records, results: make(map[string][]string), verified: make(map[string]verifiedTeardownArtifact)}
	for _, run := range runs {
		if run.Status == domain.RunStatusSucceeded {
			snapshot.logRuns = append(snapshot.logRuns, run.ID)
		}
	}
	slices.Sort(snapshot.logRuns)
	if err := h.loadTeardownResults(ctx, snapshot, records); err != nil {
		return teardownSnapshot{}, err
	}
	h.setEphemeralOperation(node.Name, ephemeralPulling)
	return snapshot, nil
}

// Result declarations belong to producers, even when a different node
// holds the bytes. Only local producers participate in unindexed log rescue.
func (h *Hub) loadTeardownResults(ctx context.Context, snapshot teardownSnapshot, records []store.NodeArtifactRecord) error {
	var ids []string
	seen := make(map[string]bool)
	for _, rec := range records {
		id := rec.Run.ID
		if rec.Run.Status == domain.RunStatusSucceeded && snapshot.results[id] == nil && !seen[id] {
			ids = append(ids, id)
			seen[id] = true
		}
	}
	if len(ids) == 0 {
		return nil
	}
	byID, err := h.store.GetRunsByIDs(ctx, ids)
	if err != nil {
		return err
	}
	var runs []domain.Run
	for _, id := range ids {
		run, ok := byID[id]
		if !ok {
			return fmt.Errorf("%w: missing artifact producer %s", domain.ErrNotFound, id)
		}
		runs = append(runs, run)
	}
	specs := make(planSpecs)
	h.preloadSpecs(ctx, runs, specs, false)
	for _, run := range runs {
		meta, err := h.runMetadataForPass(ctx, run, domain.Plan{}, specs)
		if err != nil {
			return err
		}
		paths := meta.Spec.ResultFiles
		if len(paths) == 0 {
			paths = syncer.DefaultResultFiles
		}
		snapshot.results[run.ID] = paths
	}
	return nil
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
	defer func() {
		h.reconcileMu.Lock()
		defer h.reconcileMu.Unlock()
		h.setEphemeralOperation(node.Name, 0)
		h.dirtyPlans = true
		h.kick()
	}()
	report := transport.NodeTeardownReport{Policy: policy}
	response := transport.ManageNodeResponse{Node: &node, Teardown: &report}
	finalCtx := context.WithoutCancel(ctx)

	pullCtx, cancel := context.WithTimeout(ctx, h.cfg.CollectTimeout)
	stop := context.AfterFunc(h.daemonCtx, cancel)
	defer stop()
	defer cancel()
	h.collectTeardownOutputs(pullCtx, finalCtx, snapshot, &report)
	pullErr := pullCtx.Err()
	if len(report.FailedArtifacts) != 0 {
		return response, h.deferEphemeralTeardown(finalCtx, node, &report, "artifact_retrieval",
			fmt.Errorf("failed to retrieve %d artifact(s)", len(report.FailedArtifacts)))
	}
	if pullErr != nil {
		return response, h.deferEphemeralTeardown(finalCtx, node, &report, "artifact_retrieval", pullErr)
	}

	h.reconcileMu.Lock()
	err = h.recheckTeardownArtifactsLocked(pullCtx, snapshot, &report)
	if err == nil {
		err = pullCtx.Err()
	}
	stop()
	cancel()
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
	h.forgetRetiredNodeLocked(node.ID)
	return response, h.ephemeralTeardownEvent(finalCtx, "node_teardown_completed", node, &report)
}

// recheckTeardownArtifactsLocked requires h.reconcileMu.Lock.
// May temporarily release and reacquire h.reconcileMu during I/O.
// Pinning and dependency updates can occur while files are streaming.
func (h *Hub) recheckTeardownArtifactsLocked(ctx context.Context, snapshot teardownSnapshot, report *transport.NodeTeardownReport) error {
	// Repeat all ledger checks if a changed file makes us release the lock.
	for {
		if err := h.requireNoActiveNodeRuns(ctx, snapshot.node, "node %s has active runs"); err != nil {
			return err
		}
		records, err := h.store.ListNodeArtifactSummaries(ctx, snapshot.node.ID)
		if err != nil {
			return err
		}
		if err := h.loadTeardownResults(ctx, snapshot, records); err != nil {
			return err
		}
		var failed []transport.TeardownArtifactResult
		retry := false
		for _, rec := range records {
			if !requiredTeardownArtifact(snapshot, report.Policy, rec) {
				continue
			}
			entry := teardownArtifactResult(rec)
			saved, ok := snapshot.verified[entry.ArtifactID]
			if ok && saved.sha256 == entry.SHA256 && saved.size == entry.SizeBytes && slices.ContainsFunc(rec.Locations, func(loc domain.ArtifactLocation) bool {
				return loc.LocationKind == domain.ArtifactLocationKindHub && loc.State == domain.ArtifactLocationStatePresent && loc.AbsPath == saved.hubPath
			}) {
				if saved.blob.matches(saved.hubPath) && (saved.logPath == "" || saved.log.matches(saved.logPath)) {
					continue
				}
				// Hash outside the lock, then repeat all ledger and version checks.
				h.reconcileMu.Unlock()
				saved.blob, ok = validTeardownBlob(ctx, saved.hubPath, rec.Artifact)
				if ok && saved.logPath != "" {
					saved.log, ok = validTeardownBlob(ctx, saved.logPath, rec.Artifact)
				}
				h.reconcileMu.Lock()
				if ok {
					snapshot.verified[entry.ArtifactID] = saved
					retry = true
					break
				}
			}
			entry.Reason = "artifact requires a verified Hub copy after the ledger changed during retrieval"
			if saved.logPath != "" {
				entry.Reason = "indexed log or its registered Hub copy changed during retrieval"
			}
			failed = append(failed, entry)
		}
		if retry {
			continue
		}
		if len(failed) > 0 {
			failedIDs := make(map[string]bool, len(failed))
			for _, entry := range failed {
				failedIDs[entry.ArtifactID] = true
			}
			superseded := func(entry transport.TeardownArtifactResult) bool { return failedIDs[entry.ArtifactID] }
			report.PulledArtifacts = slices.DeleteFunc(report.PulledArtifacts, superseded)
			report.SkippedArtifacts = slices.DeleteFunc(report.SkippedArtifacts, superseded)
			report.FailedArtifacts = append(report.FailedArtifacts, failed...)
			return fmt.Errorf("failed to retrieve %d artifact(s)", len(failed))
		}
		return nil
	}
}

func (h *Hub) deferEphemeralTeardown(ctx context.Context, node domain.Node, report *transport.NodeTeardownReport, stage string, cause error) error {
	report.Deferred, report.DeferredStage, report.Error = true, stage, cause.Error()
	var detail strings.Builder
	fmt.Fprintf(&detail, "policy=%s pulled=%d skipped=%d failed=%d", report.Policy, len(report.PulledArtifacts), len(report.SkippedArtifacts), len(report.FailedArtifacts))
	for _, a := range report.FailedArtifacts {
		fmt.Fprintf(&detail, "; %s/%s: %s", a.RunID, a.Name, a.Reason)
	}
	for _, warning := range report.Warnings {
		fmt.Fprintf(&detail, "; warning: %s", warning)
	}
	// The nested failure may itself be an RPC error (e.g. missing file).
	// Teardown as a whole failed its precondition, so retain that wire code.
	err := fmt.Errorf("%w: teardown deferred at %s for node %s: %v (%s)", domain.ErrPrecondition, stage, node.Name, cause, detail.String())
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

	logs := make(map[string]bool)
	for _, rec := range snapshot.records {
		if _, succeeded := snapshot.results[rec.Run.ID]; succeeded &&
			ephemeralRunOutput(snapshot.node, rec, "output.log") {
			logs[rec.Run.ID] = true
		}
	}
	runIDs := snapshot.logRuns
	logResults := make([]transport.TeardownArtifactResult, len(runIDs))
	parallelFor(len(runIDs), func(i int) {
		runID := runIDs[i]
		if logs[runID] {
			return
		}
		log := filepath.Join("runs", runID, "output.log")
		entry := transport.TeardownArtifactResult{RunID: runID, Name: "output.log"}
		if info, err := hubRoot.Lstat(log); !errors.Is(err, os.ErrNotExist) {
			if err != nil {
				entry.Reason = err.Error()
			} else if !info.Mode().IsRegular() {
				entry.Reason = "existing unindexed log is not a regular file"
			}
			logResults[i] = entry
			return
		}
		file, err := h.stageFile(ctx, hubRoot, snapshot.node, runID, "output.log", filepath.ToSlash(log), nil)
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
		entry    transport.TeardownArtifactResult
		verified verifiedTeardownArtifact
		err      error
	}
	results := make([]retrieval, len(snapshot.records))
	parallelFor(len(results), func(i int) {
		rec := snapshot.records[i]
		entry := teardownArtifactResult(rec)
		artifact := rec.Artifact
		artifact.Locations = rec.Locations
		present, version, stale := h.presentHubArtifact(ctx, hubRoot, artifact)
		var err error
		switch {
		case ctx.Err() != nil:
			err = ctx.Err()
		case present != "":
			entry.HubPath, entry.Reason = present, "already_on_hub"
		case !requiredTeardownArtifact(snapshot, report.Policy, rec):
			entry.Reason = "excluded_by_policy"
		default:
			var transferred bool
			entry.HubPath, version, transferred, err = h.pullHubArtifact(ctx, finalCtx, snapshot.node, artifact)
			if err == nil && !transferred {
				entry.Reason = "already_on_hub"
			}
		}
		if err == nil && entry.HubPath != "" {
			err = h.clearStaleHubLocations(finalCtx, stale, entry.HubPath)
		}
		verified := verifiedTeardownArtifact{hubPath: entry.HubPath, sha256: artifact.SHA256, size: artifact.SizeBytes, blob: version}
		if err == nil && logs[rec.Run.ID] && ephemeralRunOutput(snapshot.node, rec, "output.log") {
			verified.logPath = filepath.Join(h.cfg.HubHome, "runs", rec.Run.ID, "output.log")
			verified.log, err = h.restoreIndexedLog(ctx, hubRoot, artifact, verified)
		}
		results[i] = retrieval{entry, verified, err}
	})
	for _, r := range results {
		entry := r.entry
		if r.err != nil {
			entry.Reason = r.err.Error()
			report.FailedArtifacts = append(report.FailedArtifacts, entry)
			continue
		}
		if entry.HubPath != "" {
			snapshot.verified[entry.ArtifactID] = r.verified
		}
		if entry.Reason != "" {
			report.SkippedArtifacts = append(report.SkippedArtifacts, entry)
		} else {
			report.PulledArtifacts = append(report.PulledArtifacts, entry)
		}
	}
}

// restoreIndexedLog replaces only a missing or digest-mismatched indexed
// log. Copy into a private inode so writes to the log cannot alter the blob.
func (h *Hub) restoreIndexedLog(ctx context.Context, root *os.Root, artifact domain.Artifact, saved verifiedTeardownArtifact) (blobVersion, error) {
	local := filepath.Join("runs", artifact.RunID, "output.log")
	// A read error or concurrent replacement is not proof of corruption.
	if _, err := root.Lstat(local); err != nil && !errors.Is(err, os.ErrNotExist) {
		return blobVersion{}, err
	}
	before, statErr := localBlobVersion(saved.logPath)
	if statErr == nil {
		hash, size, err := hashRegularFile(ctx, saved.logPath)
		if err != nil {
			return blobVersion{}, err
		}
		if !before.matches(saved.logPath) {
			return blobVersion{}, fmt.Errorf("%s changed during verification", local)
		}
		if hash == artifact.SHA256 && size == artifact.SizeBytes {
			return before, nil
		}
	} else if !errors.Is(statErr, os.ErrNotExist) {
		return blobVersion{}, statErr
	}
	if err := ctx.Err(); err != nil {
		return blobVersion{}, err
	}
	source, err := artifactRelativePath(h.cfg.HubHome, saved.hubPath)
	if err != nil {
		return blobVersion{}, err
	}
	src, err := root.Open(source)
	if err != nil {
		return blobVersion{}, err
	}
	defer src.Close()
	dir := filepath.Dir(local)
	if err := root.MkdirAll(dir, 0700); err != nil {
		return blobVersion{}, err
	}
	temp := filepath.Join(dir, ".collect-"+domain.NewULID())
	dst, err := root.OpenFile(temp, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err != nil {
		return blobVersion{}, err
	}
	defer root.Remove(temp)
	digest := sha256.New()
	size, copyErr := io.Copy(io.MultiWriter(dst, digest), contextReader{ctx, src})
	if err := errors.Join(copyErr, dst.Close(), ctx.Err()); err != nil {
		return blobVersion{}, err
	}
	if err := verifyArtifactBytes(artifact, fmt.Sprintf("%x", digest.Sum(nil)), size); err != nil {
		return blobVersion{}, err
	}
	current, err := localBlobVersion(saved.logPath)
	if statErr == nil && (err != nil || before != current) || statErr != nil && !errors.Is(err, os.ErrNotExist) {
		return blobVersion{}, fmt.Errorf("%s changed during restoration", local)
	}
	if err := root.Rename(temp, local); err != nil {
		return blobVersion{}, err
	}
	v, ok := validTeardownBlob(ctx, saved.logPath, artifact)
	if !ok {
		return blobVersion{}, fmt.Errorf("could not verify restored %s", local)
	}
	return v, nil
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
	return slices.ContainsFunc(rec.Locations, func(loc domain.ArtifactLocation) bool {
		if loc.LocationKind != domain.ArtifactLocationKindWorker {
			return false
		}
		if loc.NodeID == node.ID {
			_, rel, err := workerArtifactPath(node, loc.AbsPath)
			if err == nil && rel == remote {
				return true
			}
		}
		// A secondary copy can have a different relative path.
		return loc.NodeID == rec.Run.NodeID && strings.HasSuffix(filepath.Clean(loc.AbsPath), "/runs/"+rec.Run.ID+"/"+remote)
	})
}
