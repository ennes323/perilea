package hub

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"maps"
	"os"
	"path"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"golang.org/x/sync/errgroup"

	"github.com/ennes323/perilea/internal/domain"
	"github.com/ennes323/perilea/internal/scheduler"
	"github.com/ennes323/perilea/internal/store"
	"github.com/ennes323/perilea/internal/transport"
)

type nodeProbeResult struct {
	probeSeq  uint64
	node      domain.Node
	worker    *workerConnection
	probe     transport.WorkerProbe
	reported  map[string]bool // All reported IDs, including terminal runs omitted from observation.
	startedAt time.Time
	probedAt  time.Time
	err       error
}

func (h *Hub) ReconcileOnce(ctx context.Context) error {
	jobs, reconcileErr := h.reconcilePass(ctx)
	for _, job := range jobs {
		select {
		case <-job.done:
			reconcileErr = errors.Join(reconcileErr, job.err)
		case <-ctx.Done():
			return errors.Join(reconcileErr, ctx.Err())
		}
	}
	if len(jobs) > 0 {
		h.reconcileMu.Lock()
		if h.dirtyPlans {
			reconcileErr = errors.Join(reconcileErr, h.advancePlansLocked(ctx))
		}
		h.reconcileMu.Unlock()
	}
	return reconcileErr
}

func (h *Hub) reconcilePass(ctx context.Context) ([]*pendingRunOutputs, error) {
	h.passMu.Lock()
	defer h.passMu.Unlock()

	// A: Probe independently of API operations that need reconcileMu.
	nodes, err := h.store.ListNodes(ctx, false)
	if err != nil {
		return nil, err
	}
	results := make([]nodeProbeResult, len(nodes))
	for _, node := range nodes {
		h.resetProbe(node.ID)
	}
	parallelFor(len(nodes), func(i int) { results[i] = h.probeForReconcile(ctx, nodes[i]) })

	// B: Apply the observations and identify terminal runs to collect.
	h.reconcileMu.Lock()
	pending, runErr, nodeErr := h.applyPollResultsLocked(ctx, results)
	reconcileErr := errors.Join(nodeErr, runErr, h.advancePlansLocked(ctx))
	// Drop reconcileMu to queue collections before releasing passMu. When
	// len(jobs) > 0 and ctx is not cancelled while waiting, ReconcileOnce
	// relocks and checks dirtyPlans before advancing plans.
	h.reconcileMu.Unlock()

	return h.collector.enqueue(h.daemonCtx, pending, false, h.collectRun), reconcileErr
}

func (h *Hub) pollNode(ctx context.Context, node domain.Node) error {
	result := h.probeForReconcile(ctx, node)
	h.reconcileMu.Lock()
	pending, runErr, nodeErr := h.applyPollResultsLocked(ctx, []nodeProbeResult{result})
	// Serialize failed-probe backoff with retirement. A stale poll that
	// was discarded after retirement has no live failure clock.
	admitted := h.nodeProbeSeq[node.ID] == result.probeSeq
	if _, failing := h.firstFailAt[node.ID]; admitted && result.err != nil && node.Status == domain.NodeStatusOffline && failing {
		h.probeMu.Lock()
		h.probeAfter[node.ID] = h.cfg.Clock().Add(min(4*h.cfg.PollInterval, h.cfg.DisconnectTimeout))
		h.probeMu.Unlock()
	}
	// Queue collections outside the lock. On success,
	// scheduleReadyLocked resumes under lock. At dispatch, scheduleDispatch
	// checks the live connection, endpoint, online status, GPUs, instance,
	// applicable plan slot and assignment conflicts.
	h.reconcileMu.Unlock()
	h.collector.enqueue(h.daemonCtx, pending, true, h.collectRun)
	if !admitted || result.err != nil {
		return errors.Join(nodeErr, runErr)
	}
	h.resetProbe(node.ID)
	if nodeErr != nil || ctx.Err() != nil {
		return errors.Join(nodeErr, runErr, ctx.Err())
	}
	// A run-level error does not invalidate the node's successful probe.
	h.reconcileMu.Lock()
	defer h.reconcileMu.Unlock()
	return errors.Join(runErr, h.scheduleReadyLocked(ctx, map[string]*workerConnection{node.ID: result.worker}))
}

func (h *Hub) collectRun(job *pendingRunOutputs) error {
	ctx := h.daemonCtx
	run, err := h.store.GetRunByID(ctx, job.report.RunID)
	if err != nil || run.Status.IsTerminal() || run.NodeID != job.node.ID || job.report.StateSeq < run.LastStateSeq {
		return err
	}

	collected, err := h.fetchRunOutputs(ctx, job.node, job.report)
	if err != nil {
		return errors.Join(fmt.Errorf("collect run %s: %w", run.ID, err), h.diagnoseFetch(ctx, run, err))
	}
	h.reconcileMu.Lock()
	defer h.reconcileMu.Unlock()
	if err := h.finishRunLocked(ctx, job.node, job.report, collected); err != nil {
		return fmt.Errorf("finalize run %s: %w", run.ID, err)
	}
	// Manual reconciliation advances once after all jobs. The poller coalesces
	// background completions before choosing fresh candidate nodes.
	h.kick(job.node.ID)
	return err
}

func (h *Hub) probeForReconcile(ctx context.Context, node domain.Node) nodeProbeResult {
	result := h.probeNode(ctx, node)
	if result.err == nil && len(result.probe.Runs) > 0 {
		h.filterTerminalReports(ctx, &result)
	}
	return result
}

// Only terminal state is stable across lock acquisition. Keep every other
// report in worker order, including duplicates, for verification under lock.
func (h *Hub) filterTerminalReports(ctx context.Context, result *nodeProbeResult) {
	reports := result.probe.Runs
	result.reported = make(map[string]bool, len(reports))
	ids := make([]string, 0, len(reports))
	for _, report := range reports {
		if !result.reported[report.RunID] {
			result.reported[report.RunID] = true
			ids = append(ids, report.RunID)
		}
	}
	terminal, err := h.store.ListSettledRunIDs(ctx, ids)
	if err != nil || len(terminal) == 0 {
		return // The normal locked path can verify the whole probe.
	}
	skip := make(map[string]bool, len(terminal))
	for _, id := range terminal {
		skip[id] = true
	}
	// A Worker may retain the original slice.
	remaining := make([]transport.WorkerRunReport, 0, len(reports)-len(terminal))
	for _, report := range reports {
		if !report.Status.IsTerminal() || !skip[report.RunID] {
			remaining = append(remaining, report)
		}
	}
	result.probe.Runs = remaining
}

func (h *Hub) probeNode(ctx context.Context, node domain.Node) nodeProbeResult {
	ctx, cancel := context.WithTimeout(ctx, h.cfg.ProbeTimeout)
	defer cancel()
	result := nodeProbeResult{node: node, probeSeq: h.probeSeq.Add(1)}
	result.worker, result.err = h.workerFor(ctx, node)
	result.startedAt = h.cfg.Clock()
	if result.err == nil {
		result.probe, result.err = result.worker.Probe(ctx)
	}
	result.probedAt = h.cfg.Clock()
	if result.err == nil {
		result.err = ctx.Err()
	}
	if result.err == nil {
		h.registry.setWorkerProbe(result.worker, result.probeSeq, result.probe)
	}
	return result
}

// Only the first observation after restart needs a wall-clock baseline.
// A replay rechecks the observation already committed before releasing the lock.
func (h *Hub) admitNodeProbeLocked(current domain.Node, result nodeProbeResult, replay bool) bool {
	if !sameWorkerEndpoint(current, result.node) {
		return false
	}
	floor, known := h.nodeProbeSeq[current.ID]
	if replay {
		return known && result.probeSeq == floor
	}
	if known {
		return result.probeSeq > floor
	}
	last := current.LastHeartbeatAt
	return last == nil || !result.probedAt.Before(*last) || last.After(h.cfg.Clock())
}

func (h *Hub) currentProbeConnection(result nodeProbeResult) bool {
	current := h.registry.current(result.node.ID)
	return current == result.worker || result.err != nil && !current.matches(result.node)
}

// applyPollResultsLocked requires h.reconcileMu.Lock.
// May temporarily release and reacquire h.reconcileMu during I/O via redispatchMissingRunsLocked.
func (h *Hub) applyPollResultsLocked(ctx context.Context, results []nodeProbeResult) (pending []pendingRunOutputs, runErr, nodeErr error) {
	specs := make(planSpecs)
	exps := make(passExperiments)
	for _, result := range results {
		if err := errors.Join(ctx.Err(), h.daemonCtx.Err()); err != nil {
			return pending, runErr, errors.Join(nodeErr, err)
		}
		node, err := h.store.GetNodeByID(ctx, result.node.ID)
		if errors.Is(err, domain.ErrNotFound) {
			continue
		}
		if err != nil {
			nodeErr = errors.Join(nodeErr, err)
			continue
		}
		if !h.admitNodeProbeLocked(node, result, false) || !h.currentProbeConnection(result) {
			continue
		}
		result.node = node
		node, err = h.applyNodeProbeLocked(ctx, result)
		if err != nil {
			nodeErr = errors.Join(nodeErr, fmt.Errorf("reconcile node %s: %w", result.node.Name, err))
		}
		if result.err != nil || node.ID == "" {
			continue
		}
		active, err := h.store.ListActiveRunsByNode(ctx, node.ID)
		if err != nil {
			nodeErr = errors.Join(nodeErr, err)
			continue
		}
		h.preloadSpecs(ctx, active, specs, false)
		runErr = errors.Join(runErr, h.updateDetachedLocked(ctx, node.ID, active, false))
		allocations := gpuAllocations(result.probe.GPUs, active)
		for _, report := range result.probe.Runs {
			terminal, err := h.observeRunLocked(ctx, node, result.probe, report, allocations, specs)
			if err != nil {
				runErr = errors.Join(runErr, fmt.Errorf("reconcile run %s: %w", report.RunID, err))
			}
			if terminal {
				pending = append(pending, pendingRunOutputs{node: node, report: report})
			}
		}
		runErr = errors.Join(runErr, h.redispatchMissingRunsLocked(ctx, node, result, active, specs, exps))
	}
	return pending, runErr, nodeErr
}

// reconcileNodeLocked requires h.reconcileMu.Lock.
// May temporarily release and reacquire h.reconcileMu during I/O.
func (h *Hub) reconcileNodeLocked(ctx context.Context, node domain.Node) (domain.Node, error) {
	// Probe outside the lock, then reload by ID and discard the result if
	// the endpoint changed or a newer heartbeat arrived.
	h.reconcileMu.Unlock()
	result := h.probeForReconcile(ctx, node)
	h.reconcileMu.Lock()
	current, err := h.store.GetNodeByID(ctx, node.ID)
	if err != nil {
		return node, err
	}
	if !h.admitNodeProbeLocked(current, result, false) || !h.currentProbeConnection(result) {
		return current, nil
	}
	result.node = current
	updated, err := h.reconcileInlineProbeLocked(ctx, result)
	if result.err != nil {
		updated.Warnings = append(updated.Warnings, fmt.Sprintf("node %s probe failed: %v", node.Name, result.err))
	}
	return updated, err
}

func (h *Hub) prepareReplay(ctx context.Context, worker *workerConnection, node domain.Node, run domain.Run, specs planSpecs, exps passExperiments) (transport.RunSpec, bool, error) {
	meta, err := h.dispatchMetadata(ctx, run, domain.Plan{}, specs)
	if err != nil {
		return transport.RunSpec{}, false, err
	}
	spec, err := h.rebuildDispatchWithMetadata(ctx, run, node, meta, specs, exps)
	if node.Mode != domain.NodeModeLocal {
		return spec, err == nil, err
	}
	if err != nil {
		return transport.RunSpec{}, false, err
	}
	ready, err := h.prepareAndVerifyLocal(ctx, worker, node, run, meta)
	return spec, ready, err
}

// redispatchMissingRunsLocked requires h.reconcileMu.Lock.
// May temporarily release and reacquire h.reconcileMu during I/O via dispatchRunLocked.
func (h *Hub) redispatchMissingRunsLocked(ctx context.Context, node domain.Node, result nodeProbeResult, active []domain.Run, specs planSpecs, exps passExperiments) error {
	var retryErr error
	var expIDs []string
	seen := make(map[string]bool)
	for _, run := range active {
		if run.Status == domain.RunStatusAssigned && !result.reported[run.ID] && !seen[run.ExperimentID] && exps[run.ExperimentID].ID == "" {
			expIDs = append(expIDs, run.ExperimentID)
			seen[run.ExperimentID] = true
		}
	}
	h.preloadExperiments(ctx, exps, expIDs)
	for _, run := range active {
		if h.daemonCtx.Err() != nil {
			return errors.Join(retryErr, h.daemonCtx.Err())
		}
		if run.Status == domain.RunStatusPreparing || run.Status == domain.RunStatusRunning {
			if result.reported[run.ID] || h.inflightDispatch[run.ID] != nil {
				delete(h.missingReports, run.ID)
				h.clearDiagnostic(run.ID, "run_report_missing")
			} else if result.node.LastHeartbeatAt == nil || !result.startedAt.Before(*result.node.LastHeartbeatAt) {
				reason := fmt.Sprintf("node %s instance %q omitted %s run at sequence %d from consecutive probes; inspect the Worker before cancel or mark_lost", node.Name, node.InstanceID, run.Status, run.LastStateSeq)
				if h.missingReports[run.ID] == reason {
					retryErr = errors.Join(retryErr, h.diagnose(ctx, run, "run_report_missing", reason))
				} else {
					h.clearDiagnostic(run.ID, "run_report_missing")
				}
				h.missingReports[run.ID] = reason
			}
			continue
		}
		if run.Status != domain.RunStatusAssigned || h.inflightDispatch[run.ID] != nil {
			continue
		}
		attempt, attempted := h.dispatchAttempts[run.ID]
		if result.reported[run.ID] {
			if attempt.rejections != 0 {
				attempt.rejections = 0
				h.dispatchAttempts[run.ID] = attempt
			}
			continue
		}
		lastAttempt := run.CreatedAt
		if attempted {
			lastAttempt = attempt.lastAttempt
		}
		// A probe that started before a recent dispatch cannot confirm absence.
		if result.startedAt.Sub(lastAttempt) < h.cfg.ProbeTimeout {
			continue
		}
		// Rebuild and upload before the last local manifest check. The
		// assignment owns its GPUs, so replay rechecks identity and ownership
		// without applying the admission limits for a new reservation.
		h.reconcileMu.Unlock()
		spec, ready, prepErr := h.prepareReplay(ctx, result.worker, node, run, specs, exps)
		h.reconcileMu.Lock()
		if h.inflightDispatch[run.ID] != nil || h.registry.current(node.ID) != result.worker || h.dispatchAttempts[run.ID] != attempt {
			continue
		}
		latest, err := h.store.GetNodeByID(ctx, node.ID)
		if err != nil {
			retryErr = errors.Join(retryErr, err)
			continue
		}
		if latest.InstanceID != node.InstanceID || !h.admitNodeProbeLocked(latest, result, true) {
			continue
		}
		current, err := h.store.GetRunByID(ctx, run.ID)
		if err != nil {
			retryErr = errors.Join(retryErr, err)
			continue
		}
		if current.Status != domain.RunStatusAssigned || current.NodeID != node.ID {
			continue
		}
		if current.CreatedByPlanID != "" {
			refs, err := h.store.CountActiveSlotsByRun(ctx, current.ID)
			if err != nil {
				retryErr = errors.Join(retryErr, err)
				continue
			}
			if refs == 0 {
				continue
			}
		}
		if prepErr == nil && !ready {
			continue
		}
		var cached *prepareBackoffError
		if prepErr != nil && !errors.As(prepErr, &cached) {
			attempt.lastAttempt = h.cfg.Clock()
			if h.recordDispatchResultLocked(current.ID, attempt, true, prepErr) {
				_, err = h.failRejectedRunLocked(ctx, current, prepErr)
				retryErr = errors.Join(retryErr, err)
				continue
			}
		}
		err = prepErr
		if err == nil && !h.supportsSpec(node, result.worker, spec) {
			err = fmt.Errorf("%w: worker %s has no version for remote asset fields", domain.ErrPrecondition, node.Name)
		}
		if err != nil {
			retryErr = errors.Join(retryErr, h.diagnose(ctx, current, "run_dispatch_blocked", err.Error()))
		} else {
			h.clearDiagnostic(run.ID, "run_dispatch_blocked")
			_, err = h.dispatchRunLocked(ctx, result.worker, node, current, spec, true)
		}
		if err != nil {
			retryErr = errors.Join(retryErr, fmt.Errorf("retry dispatch for run %s: %w", run.ID, err))
		}
	}
	return retryErr
}

// reconcileInlineProbeLocked requires h.reconcileMu.Lock.
// May temporarily release and reacquire h.reconcileMu during I/O.
// Inline probes keep local registration and undrain behavior. Remote collection
// waits for the poller so file transfers never hold reconcileMu.
func (h *Hub) reconcileInlineProbeLocked(ctx context.Context, result nodeProbeResult) (domain.Node, error) {
	node, err := h.applyNodeProbeLocked(ctx, result)
	if err != nil || result.err != nil {
		return node, err
	}
	active, err := h.store.ListActiveRunsByNode(ctx, node.ID)
	if err != nil {
		return node, err
	}
	specs := make(planSpecs)
	h.preloadSpecs(ctx, active, specs, false)
	err = errors.Join(err, h.updateDetachedLocked(ctx, node.ID, active, false))
	allocations := gpuAllocations(result.probe.GPUs, active)
	for _, report := range result.probe.Runs {
		terminal, reportErr := h.observeRunLocked(ctx, node, result.probe, report, allocations, specs)
		if terminal && !h.collector.isCollecting(report.RunID) {
			if node.Mode.IsRemote() || h.polling.Load() {
				h.kick(node.ID)
			} else {
				var collected map[string]collectedFile
				// Fetch terminal outputs outside the lock. After relocking, finishRunLocked
				// reloads the run and checks that it is nonterminal, still belongs to
				// this node and has no newer sequence before publishing.
				h.reconcileMu.Unlock()
				collected, reportErr = h.fetchRunOutputs(ctx, node, report)
				h.reconcileMu.Lock()
				if reportErr == nil {
					reportErr = h.finishRunLocked(ctx, node, report, collected)
				}
			}
		}
		err = errors.Join(err, reportErr)
	}
	return node, err
}

func (h *Hub) emitProbeSkewLocked(ctx context.Context, result nodeProbeResult) {
	node, probe := result.node, result.probe
	if !h.registry.reserveSkew(node.ID, result.worker, result.probeSeq, probe.Version, h.cfg.Version) {
		return
	}
	version := probe.Version

	payload, _ := json.Marshal(map[string]string{
		"node_id": node.ID, "worker_version": version, "hub_version": h.cfg.Version,
	})
	if err := h.appendEvent(ctx, "node_version_skew", domain.Run{}, payload); err != nil {
		h.registry.forgetSkew(node.ID, version)
		slog.Warn("Hub could not record worker version skew", "node", node.ID, "error", err)
	}
}

func (h *Hub) workerVersion(node domain.Node, expected *workerConnection) string {
	return h.registry.workerVersion(node, expected)
}

// applyNodeProbeLocked requires h.reconcileMu.Lock.
func (h *Hub) applyNodeProbeLocked(ctx context.Context, result nodeProbeResult) (domain.Node, error) {
	node, probe := result.node, result.probe
	if ctx.Err() != nil {
		return node, ctx.Err()
	}
	if result.err != nil {
		h.nodeProbeSeq[node.ID] = result.probeSeq
		h.registry.evictUnlessNewer(node, result.worker, false, result.probeSeq)
		firstFail, failing := h.firstFailAt[node.ID]
		if !failing {
			firstFail = result.probedAt
			h.firstFailAt[node.ID] = firstFail
		}
		since := firstFail
		if node.LastHeartbeatAt != nil {
			since = *node.LastHeartbeatAt
		}
		if result.probedAt.Sub(since) < h.cfg.DisconnectTimeout {
			return node, nil
		}
		h.registry.evictUnlessNewer(node, result.worker, true, result.probeSeq)
		var offlineErr error
		if node.Status != domain.NodeStatusOffline && node.Status != domain.NodeStatusDraining {
			if err := h.store.SetNodeStatus(ctx, node.ID, domain.NodeStatusOffline); err != nil {
				return node, err
			}
			node.Status = domain.NodeStatusOffline
			slog.Info("node offline", "node_id", node.ID, "node", node.Name, "error", result.err)
			offlineErr = h.event(ctx, "node_offline", node.ID, domain.Run{})
		}
		return node, errors.Join(offlineErr, h.setDetachedLocked(ctx, node.ID, true))
	}

	gpus, err := json.Marshal(probe.GPUs)
	if err != nil {
		return domain.Node{}, err
	}
	host, err := json.Marshal(probe.Host)
	if err != nil {
		return domain.Node{}, err
	}
	cache, err := json.Marshal(probe.Cache)
	if err != nil {
		return domain.Node{}, err
	}
	status := domain.NodeStatusOnline
	if node.Status == domain.NodeStatusDraining {
		status = node.Status
	}
	updated, err := h.store.UpdateNodeProbe(ctx, node.ID, probe.NodeInstanceID, status, gpus, host, cache, result.probedAt)
	if err != nil {
		return updated, err
	}
	delete(h.firstFailAt, node.ID)
	h.nodeProbeSeq[node.ID] = max(h.nodeProbeSeq[node.ID], result.probeSeq)
	h.emitProbeSkewLocked(ctx, result)
	if updated.Status == domain.NodeStatusOnline && node.Status != updated.Status {
		slog.Info("node online", "node_id", node.ID, "node", node.Name)
	}
	return updated, nil
}

// setDetachedLocked requires h.reconcileMu.Lock.
func (h *Hub) setDetachedLocked(ctx context.Context, nodeID string, detached bool) error {
	runs, err := h.store.ListActiveRunsByNode(ctx, nodeID)
	if err != nil {
		return err
	}
	return h.updateDetachedLocked(ctx, nodeID, runs, detached)
}

// updateDetachedLocked requires h.reconcileMu.Lock.
func (h *Hub) updateDetachedLocked(ctx context.Context, nodeID string, runs []domain.Run, detached bool) error {
	var updateErr error
	for _, run := range runs {
		index := slices.Index(run.HealthFlags, domain.HealthFlagDetached)
		if detached == (index >= 0) {
			continue
		}
		if detached {
			run.HealthFlags = append(run.HealthFlags, domain.HealthFlagDetached)
		} else {
			run.HealthFlags = slices.Delete(run.HealthFlags, index, index+1)
		}
		if _, err := h.store.SetRunHealthFlags(ctx, run.ID, run.HealthFlags); err != nil {
			updateErr = errors.Join(updateErr, err)
			continue
		}
		if detached {
			updateErr = errors.Join(updateErr, h.event(ctx, "run_detached", nodeID, run))
		}
	}
	return updateErr
}

// A blocked run is terminal, but does not confirm workload exit. A Worker
// reports lost only after both the shim and workload are gone.
func workerConfirmedExit(status domain.RunStatus) bool {
	switch status {
	case domain.RunStatusSucceeded, domain.RunStatusFailed, domain.RunStatusCancelled, domain.RunStatusLost:
		return true
	}
	return false
}

// observeRunLocked requires h.reconcileMu.Lock.
func (h *Hub) observeRunLocked(ctx context.Context, node domain.Node, probe transport.WorkerProbe, report transport.WorkerRunReport, allocations map[string]scheduler.GPUAllocation, specs planSpecs) (bool, error) {
	run, err := h.store.GetRunByID(ctx, report.RunID)
	if errors.Is(err, domain.ErrNotFound) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if run.NodeID == node.ID && run.Status == domain.RunStatusLost && report.StateSeq >= run.LastStateSeq && workerConfirmedExit(report.Status) {
		return false, h.releaseLostLocked(ctx, run, false, string(report.Status))
	}
	if run.NodeID != node.ID || run.Status.IsTerminal() || report.StateSeq < run.LastStateSeq {
		return false, nil
	}
	if !report.Status.Valid() {
		return false, fmt.Errorf("%w: unknown worker run status %q", domain.ErrInvalidArgument, report.Status)
	}

	if err := h.reconcileHealthLocked(ctx, run, probe, report, allocations, specs); err != nil {
		return false, err
	}
	if report.Status.IsTerminal() {
		return true, nil
	}
	_, err = h.applyRunStateLocked(ctx, node.ID, store.UpdateRunStateParams{
		RunID: run.ID, Status: report.Status, StateSeq: report.StateSeq, StartedAt: report.StartTime,
	}, "")
	return false, err
}

// finishRunLocked requires h.reconcileMu.Lock.
func (h *Hub) finishRunLocked(ctx context.Context, node domain.Node, report transport.WorkerRunReport, collected map[string]collectedFile) error {
	h.workspaceGate.RLock()
	defer h.workspaceGate.RUnlock()
	run, err := h.store.GetRunByID(ctx, report.RunID)
	if err != nil || run.Status.IsTerminal() || run.NodeID != node.ID || report.StateSeq < run.LastStateSeq {
		return err
	}
	outputs, metrics, err := h.indexRunOutputs(node, report, collected)
	if err != nil {
		return errors.Join(err, h.diagnose(ctx, run, "run_collection_failed", err.Error()))
	}
	details := map[string]string{"node_id": node.ID}
	var warnings []string
	if report.OutputWarning != "" {
		details["output_warning"] = report.OutputWarning
		warnings = mergeRunWarnings(run.Warnings, []string{report.OutputWarning})
	}
	payload, err := json.Marshal(details)
	if err != nil {
		return err
	}
	if report.FailureReason == "" {
		switch {
		case run.FailureReason != "":
			report.FailureReason = run.FailureReason
		case report.TermSignal != "":
			report.FailureReason = "terminated by " + report.TermSignal
		case report.ExitCode != nil && *report.ExitCode != 0:
			report.FailureReason = fmt.Sprintf("exit code %d", *report.ExitCode)
		}
	}
	result, err := h.store.PublishRunOutputs(ctx, store.PublishRunOutputsParams{
		RunID: run.ID, Outputs: outputs,
		Event: &domain.Event{TS: h.cfg.Clock(), ExperimentID: run.ExperimentID, PlanID: run.CreatedByPlanID, RunID: run.ID, Type: "run_" + string(report.Status), Payload: payload},
		State: &store.UpdateRunStateParams{
			RunID: run.ID, Status: report.Status, StateSeq: report.StateSeq, StartedAt: report.StartTime,
			EndedAt: report.EndedAt, ExitCode: report.ExitCode, TermSignal: report.TermSignal,
			FailureReason: report.FailureReason, Metrics: metrics, Warnings: warnings,
		},
	})
	if err != nil {
		// Diagnose deterministic conflicts immediately. A single transient
		// rollback must not wake waiters, but repeated failures need visibility.
		reason := "publish run outputs: " + err.Error()
		cause := diagnosticCause(reason)
		repeated := h.publishFailures[run.ID] == cause
		h.publishFailures[run.ID] = cause
		if repeated || errors.Is(err, domain.ErrInvalidArgument) || errors.Is(err, domain.ErrConflict) || errors.Is(err, domain.ErrPrecondition) {
			return errors.Join(err, h.diagnose(ctx, run, "run_collection_failed", reason))
		}
		return err
	}
	if result.Applied {
		h.forgetTerminalRunLocked(run.ID)
		h.dirtyPlans = true
		h.notifyEvents(run)
	}
	return err
}

// reconcileHealthLocked requires h.reconcileMu.Lock.
func (h *Hub) reconcileHealthLocked(ctx context.Context, run domain.Run, probe transport.WorkerProbe, report transport.WorkerRunReport, allocations map[string]scheduler.GPUAllocation, specs planSpecs) error {
	meta, err := h.runMetadataForPass(ctx, run, domain.Plan{}, specs)
	if err != nil {
		if !report.Status.IsTerminal() {
			return err
		}
		// Dispatch inputs are optional for health on a completed workload.
		slog.Warn("using ledger GPU count for terminal health check", "run", run.ID, "error", err)
		meta = runMetadata{GPUsRequired: len(run.GPUIDs)}
	}
	var allUtils, unsharedUtils []int
	for _, gpu := range probe.GPUs {
		matchedID := ""
		if gpu.UUID != "" && slices.Contains(run.GPUIDs, gpu.UUID) {
			matchedID = gpu.UUID
		} else if idx := strconv.Itoa(gpu.Index); slices.Contains(run.GPUIDs, idx) {
			matchedID = idx
		}
		if matchedID == "" {
			continue
		}
		allUtils = append(allUtils, gpu.UtilPercent)
		if allocations[matchedID].ActiveRuns <= 1 && (gpu.UUID == "" || allocations[gpu.UUID].ActiveRuns <= 1) {
			unsharedUtils = append(unsharedUtils, gpu.UtilPercent)
		}
	}
	sharedGPU := len(run.GPUIDs) > 0 && len(unsharedUtils) == 0 && slices.ContainsFunc(run.GPUIDs, func(id string) bool {
		return allocations[id].ActiveRuns > 1
	})
	utils := allUtils
	if len(unsharedUtils) > 0 {
		utils = unsharedUtils
	}
	reported := run
	reported.Status, reported.TermSignal = report.Status, report.TermSignal
	flags := scheduler.EvaluateHealthFlags(scheduler.HealthInput{
		Run: reported, GPUsRequired: meta.GPUsRequired, SharedGPU: sharedGPU, StallTimeoutSeconds: meta.Spec.StallTimeoutSeconds,
		LogIdleSeconds: report.LogIdleSeconds, LastLogLine: report.LastLogLine, AssignedGPUUtils: utils,
		NodeRAMAvailMiB: probe.Host.RAMAvailMiB, NodeRAMAvailKnown: probe.Host.RAMAvailKnown,
		CancelRequested: report.Status == domain.RunStatusCancelled,
	})
	if report.Status.IsTerminal() {
		for _, flag := range run.HealthFlags {
			if !slices.Contains(flags, flag) {
				flags = append(flags, flag)
			}
		}
		slices.Sort(flags)
	}
	if slices.Equal(flags, run.HealthFlags) {
		return nil
	}
	updated, err := h.store.SetRunHealthFlags(ctx, run.ID, flags)
	if err != nil {
		return err
	}
	for _, flag := range flags {
		if !slices.Contains(run.HealthFlags, flag) {
			err = errors.Join(err, h.event(context.WithoutCancel(ctx), "run_"+string(flag), run.NodeID, updated))
		}
	}
	return err
}

func mergeRunWarnings(current, additions []string) []string {
	if len(additions) == 0 {
		return nil // A nil update leaves the ledger warnings unchanged.
	}
	for _, warning := range additions {
		if !slices.Contains(current, warning) {
			current = append(current, warning)
		}
	}
	return current
}

// applyWorkerReplyLocked requires h.reconcileMu.Lock.
// May temporarily release and reacquire h.reconcileMu during I/O.
func (h *Hub) applyWorkerReplyLocked(ctx context.Context, node domain.Node, worker *workerConnection, params store.UpdateRunStateParams) (domain.Run, error) {
	if !params.Status.IsTerminal() {
		return h.applyRunStateLocked(ctx, node.ID, params, "")
	}

	current, err := h.store.GetRunByID(ctx, params.RunID)
	if err != nil || current.Status.IsTerminal() || params.StateSeq < current.LastStateSeq {
		return current, err
	}
	if params.ActualEnv != nil || params.Warnings != nil {
		h.workspaceGate.RLock()
		current, _, err = h.store.UpdateRunState(ctx, store.UpdateRunStateParams{
			RunID: params.RunID, ActualEnv: params.ActualEnv, Warnings: mergeRunWarnings(current.Warnings, params.Warnings),
		})
		h.workspaceGate.RUnlock()
		if err != nil {
			return current, err
		}
	}
	if node.Mode.IsRemote() || h.polling.Load() {
		h.kick(node.ID)
		return current, nil
	}
	if h.collector.isCollecting(params.RunID) {
		return current, nil
	}
	// Dispatch and Cancel replies omit output paths and exit metadata.
	probeCtx, cancel := context.WithTimeout(ctx, h.cfg.ProbeTimeout)
	// Probe outside the lock. Recheck sequence and connection before using
	// the reply. Only a matching terminal report at least as new
	// as the reply reaches observeRunLocked for ownership, status and sequence checks.
	seq := h.probeSeq.Add(1)
	h.reconcileMu.Unlock()
	probe, probeErr := worker.Probe(probeCtx)
	result := nodeProbeResult{node: node, worker: worker, probe: probe, probeSeq: seq, probedAt: h.cfg.Clock(), err: probeErr}
	cancel()
	h.reconcileMu.Lock()
	if ctx.Err() != nil {
		return current, ctx.Err()
	}
	if !h.admitNodeProbeLocked(node, result, false) || h.registry.current(node.ID) != worker {
		return current, nil
	}
	if probeErr != nil {
		h.registry.evictUnlessNewer(node, worker, false, seq)
		return current, ctx.Err()
	}
	h.registry.setWorkerProbe(worker, seq, probe)
	h.emitProbeSkewLocked(ctx, result)
	for _, report := range probe.Runs {
		if report.RunID == params.RunID && report.Status.IsTerminal() && report.StateSeq >= params.StateSeq {
			terminal, err := h.observeRunLocked(ctx, node, probe, report, nil, nil)
			if err != nil || !terminal {
				return current, err
			}
			// Fetch outside the lock. Once relocked, finishRunLocked checks for a
			// nonterminal run on this node with no newer sequence before publication.
			// Reload the current run for the caller.
			h.reconcileMu.Unlock()
			collected, err := h.fetchRunOutputs(ctx, node, report)
			h.reconcileMu.Lock()
			if ctx.Err() != nil {
				return current, ctx.Err()
			}
			if err != nil {
				return current, errors.Join(err, h.diagnoseFetch(ctx, current, err))
			}
			if err := h.finishRunLocked(ctx, node, report, collected); err != nil {
				return current, err
			}
			return h.store.GetRunByID(ctx, current.ID)
		}
	}
	return current, ctx.Err()
}

// applyRunStateLocked requires h.reconcileMu.Lock.
func (h *Hub) applyRunStateLocked(ctx context.Context, nodeID string, params store.UpdateRunStateParams, eventType string) (domain.Run, error) {
	h.workspaceGate.RLock()
	defer h.workspaceGate.RUnlock()
	current, err := h.store.GetRunByID(ctx, params.RunID)
	if err != nil || current.Status.IsTerminal() || params.StateSeq < current.LastStateSeq {
		return current, err
	}
	params.Warnings = mergeRunWarnings(current.Warnings, params.Warnings)
	var applied bool
	if params.Status.IsTerminal() {
		if eventType == "" {
			eventType = "run_" + string(params.Status)
		}
		payload, payloadErr := json.Marshal(map[string]string{"node_id": nodeID})
		if payloadErr != nil {
			return current, payloadErr
		}
		current, _, applied, err = h.store.TransitionRunTerminalWithEvent(ctx, params, domain.Event{
			TS: h.cfg.Clock(), ExperimentID: current.ExperimentID, PlanID: current.CreatedByPlanID,
			RunID: current.ID, Type: eventType, Payload: payload,
		})
		if err == nil && applied {
			h.dirtyPlans = true
			h.notifyEvents(current)
		}
	} else {
		current, applied, err = h.store.UpdateRunState(ctx, params)
	}
	if errors.Is(err, domain.ErrConflict) && current.Status.IsTerminal() {
		return current, nil
	}
	if err == nil && applied {
		if current.Status.IsTerminal() {
			h.forgetTerminalRunLocked(current.ID)
		} else if current.Status != domain.RunStatusAssigned {
			delete(h.dispatchAttempts, current.ID)
		}
	}
	return current, err
}

func (h *Hub) event(ctx context.Context, eventType, nodeID string, run domain.Run) error {
	payload, err := json.Marshal(map[string]string{"node_id": nodeID})
	if err != nil {
		return err
	}
	return h.appendEvent(ctx, eventType, run, payload)
}

func (h *Hub) assetEvent(ctx context.Context, eventType string, run domain.Run, key prepareKey, assetErr error, warnings []string) error {
	payload := struct {
		NodeID    string              `json:"node_id"`
		Kind      scheduler.AssetKind `json:"kind"`
		ID        string              `json:"id"`
		Error     string              `json:"error,omitempty"`
		ErrorKind string              `json:"error_kind,omitempty"`
		Warnings  []string            `json:"warnings,omitempty"`
	}{NodeID: key.nodeID, Kind: key.key.Kind, ID: key.key.ID, Warnings: warnings}
	if assetErr != nil {
		payload.Error = assetErr.Error()
		var failure *prepareError
		if errors.As(assetErr, &failure) {
			payload.ErrorKind = failure.kind
		}
	}
	data, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	return h.appendEvent(ctx, eventType, run, data)
}

type diagnosticKey struct{ runID, kind string }

type runDiagnostic struct {
	cause  string // stable across retry attempts
	reason string // unmodified message from the first failed attempt
}

// Staging uses a ULID for collection and decimal CreateTemp/MkdirTemp
// suffixes elsewhere. Keep the operation, filename prefix and error details.
var collectionTemp = regexp.MustCompile(`\.collect-[0-9A-HJKMNP-TV-Z]{26}\b`)
var stagingTemp = regexp.MustCompile(`(\.(?:upstream|perilea-stage|blob|hub-json)-|files-from-|[/\\]tmp[/\\])[0-9]{1,10}\b`)

// For other CreateTemp patterns, match a long decimal suffix on a path
// component without collapsing ordinary short indices such as epoch-2.
var genericTemp = regexp.MustCompile(`([/\\][\w.-]*[[:alpha:]_.-]|(?:^|[\s"'])[\w.-]+[-_.])[0-9]{6,10}\b`)

func diagnosticCause(reason string) string {
	reason = collectionTemp.ReplaceAllString(reason, ".collect-<id>")
	reason = stagingTemp.ReplaceAllString(reason, "$1<id>")
	return genericTemp.ReplaceAllString(reason, "$1<id>")
}

// errgroup reports whichever concurrent file failed first. Normalize the
// requested filename and volatile staging suffix so alternating files with the
// same fault collapse to one cause while a genuinely new fault still emits.
type outputBatchError struct {
	err   error
	cause string
}

func (e *outputBatchError) Error() string { return e.err.Error() }
func (e *outputBatchError) Unwrap() error { return e.err }

func batchFetchError(err error, remote, local string) error {
	cause := diagnosticCause(err.Error())
	if remote != "" {
		cause = strings.ReplaceAll(cause, remote, "<file>")
	}
	if local != "" && local != remote {
		cause = strings.ReplaceAll(cause, local, "<file>")
	}
	return &outputBatchError{err: err, cause: cause}
}

func (h *Hub) diagnoseFetch(ctx context.Context, run domain.Run, err error) error {
	var batch *outputBatchError
	if errors.As(err, &batch) {
		return h.recordDiagnostic(ctx, run, "run_collection_failed", runDiagnostic{cause: batch.cause, reason: err.Error()})
	}
	return h.diagnose(ctx, run, "run_collection_failed", err.Error())
}

func (h *Hub) diagnose(ctx context.Context, run domain.Run, kind, reason string) error {
	return h.recordDiagnostic(ctx, run, kind, runDiagnostic{cause: diagnosticCause(reason), reason: reason})
}

// Publish once per persistent cause. A failed event append remains retryable.
func (h *Hub) recordDiagnostic(ctx context.Context, run domain.Run, kind string, diagnostic runDiagnostic) error {
	if ctx.Err() != nil {
		return ctx.Err()
	}
	key := diagnosticKey{run.ID, kind}
	h.diagnosticMu.Lock()
	defer h.diagnosticMu.Unlock()
	if previous, ok := h.diagnostics[key]; ok && previous.cause == diagnostic.cause {
		return nil
	}
	payload, _ := json.Marshal(map[string]string{"node_id": run.NodeID, "reason": diagnostic.reason})
	if err := h.appendEvent(ctx, kind, run, payload); err != nil {
		return err
	}
	h.diagnostics[key] = diagnostic
	return nil
}

func (h *Hub) clearDiagnostic(id, kind string) {
	h.diagnosticMu.Lock()
	delete(h.diagnostics, diagnosticKey{id, kind})
	h.diagnosticMu.Unlock()
}

// Terminal transitions, including operator loss, release only volatile
// bookkeeping. Keep the on-disk retry inputs and ledger reservations.
func (h *Hub) forgetTerminalRunLocked(id string) {
	delete(h.dispatchAttempts, id)
	h.metadata.mu.Lock()
	delete(h.metadata.byID, id)
	h.metadata.mu.Unlock()
	h.capacityMu.Lock()
	delete(h.capacityReasons, id)
	h.capacityMu.Unlock()
	h.prep.mu.Lock()
	for _, failure := range h.prep.failures {
		delete(failure.blocked, id)
	}
	h.prep.mu.Unlock()
	delete(h.missingReports, id)
	delete(h.publishFailures, id)
	for _, kind := range []string{"run_dispatch_blocked", "run_collection_failed", "run_report_missing"} {
		h.clearDiagnostic(id, kind)
	}
}

func (h *Hub) appendEvent(ctx context.Context, eventType string, run domain.Run, payload json.RawMessage) error {
	_, err := h.store.AppendEvent(ctx, domain.Event{
		TS: h.cfg.Clock(), ExperimentID: run.ExperimentID, PlanID: run.CreatedByPlanID,
		RunID: run.ID, Type: eventType, Payload: payload,
	})
	if err == nil {
		h.notifyEvents(run)
	}
	return err
}

func collectedResultPath(rel string) string {
	first, _, _ := strings.Cut(rel, "/")
	switch first {
	case "output.log", "state.json", "exit.json", "dispatch_meta.json", "out", "upstream_manifest.json":
		return "out/" + rel
	}
	return rel
}

type collectedFile struct {
	temp   string
	name   string
	sha256 string
	size   int64
}

func (h *Hub) fetchRunOutputs(ctx context.Context, node domain.Node, report transport.WorkerRunReport) (map[string]collectedFile, error) {
	ctx, cancel := context.WithTimeout(ctx, h.cfg.CollectTimeout)
	defer cancel()
	runs, err := os.OpenRoot(filepath.Join(h.cfg.HubHome, "runs"))
	if err != nil {
		return nil, err
	}
	defer runs.Close()
	if err := runs.MkdirAll(report.RunID, 0o700); err != nil {
		return nil, err
	}
	root, err := runs.OpenRoot(report.RunID)
	if err != nil {
		return nil, err
	}
	defer root.Close()
	strict := report.Status == domain.RunStatusSucceeded
	fetchFailed := func(err error) bool {
		return errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) ||
			(node.Mode.IsRemote() && err != nil &&
				!transport.IsResponseError(err) && !errors.Is(err, domain.ErrNotFound))
	}
	type outputRequest struct {
		remote, local                 string
		index, required, optionalMeta bool
	}
	requests := []outputRequest{{remote: "output.log", local: "output.log", index: true, required: true}}
	seen := make(map[string]bool)
	for _, rel := range report.ResultFiles {
		if !fs.ValidPath(rel) || rel == "." {
			return nil, fmt.Errorf("%w: invalid result file path %q", domain.ErrInvalidArgument, rel)
		}
		if seen[rel] {
			continue
		}
		seen[rel] = true
		requests = append(requests, outputRequest{remote: "out/" + rel, local: collectedResultPath(rel), index: true, required: true})
	}
	for _, name := range []string{"state.json", "exit.json"} {
		requests = append(requests, outputRequest{remote: name, local: name})
	}
	for _, name := range []string{"resolved_config.json", "manifest.json"} {
		if !seen[name] {
			requests = append(requests, outputRequest{remote: "out/" + name, local: name, optionalMeta: true})
		}
	}
	// A sibling can fail after this file finishes. Keep every download private
	// until the complete set has passed its transfer checks.
	files := make([]collectedFile, len(requests))
	defer func() {
		for _, file := range files {
			if file.temp != "" {
				_ = root.Remove(file.temp)
			}
		}
	}()
	group, fetchCtx := errgroup.WithContext(ctx)
	group.SetLimit(2)
	for i, req := range requests {
		if fetchCtx.Err() != nil {
			break
		}
		group.Go(func() error {
			file, err := h.stageFile(fetchCtx, root, node, report.RunID, req.remote, req.local, nil)
			if err != nil {
				optionalMissing := !req.required && (errors.Is(err, domain.ErrNotFound) || req.optionalMeta && (errors.Is(err, domain.ErrInvalidArgument) || errors.Is(err, os.ErrPermission)))
				if fetchFailed(err) || strict && !optionalMissing {
					return batchFetchError(err, req.remote, req.local)
				}
				return nil
			}
			if req.remote == "output.log" && file.temp != "" {
				if err := root.Rename(file.temp, file.name); err != nil {
					_ = root.Remove(file.temp)
					return batchFetchError(err, req.remote, req.local)
				}
				file.temp = ""
			}
			files[i] = file
			return nil
		})
	}
	if err := errors.Join(group.Wait(), ctx.Err()); err != nil {
		return nil, err
	}
	collected := make(map[string]collectedFile, len(report.ResultFiles)+1)
	for i, req := range requests {
		file := &files[i]
		if file.name == "" {
			continue
		}
		if file.temp != "" {
			if err := root.Rename(file.temp, file.name); err != nil {
				return nil, err
			}
			file.temp = ""
		}
		if req.index {
			collected[req.remote] = *file
		}
	}
	return collected, ctx.Err()
}

var errRunJSONTooLarge = errors.New("run JSON exceeds 8 MiB")

// Bound interpretation only. The file remains available in full as an output.
func readRunJSON(home, runID, name string) ([]byte, error) {
	root, err := os.OpenRoot(filepath.Join(home, "runs", runID))
	if err != nil {
		return nil, err
	}
	defer root.Close()
	f, err := root.OpenFile(name, os.O_RDONLY|syscall.O_NONBLOCK, 0)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil {
		return nil, err
	}
	if !info.Mode().IsRegular() {
		return nil, fmt.Errorf("not a regular file: %s", name)
	}
	const limit = 8 << 20
	if info.Size() > limit {
		return nil, errRunJSONTooLarge
	}
	data, err := io.ReadAll(io.LimitReader(f, limit+1))
	if len(data) > limit {
		return nil, errRunJSONTooLarge
	}
	return data, err
}

func (h *Hub) indexRunOutputs(node domain.Node, report transport.WorkerRunReport, collected map[string]collectedFile) ([]store.RunOutput, json.RawMessage, error) {
	outputs := make([]store.RunOutput, 0, len(collected)+len(report.Artifacts))
	var metrics json.RawMessage
	for _, name := range []string{"results.json", "metrics.json"} {
		file, ok := collected["out/"+name]
		if !ok {
			continue
		}
		data, err := readRunJSON(h.cfg.HubHome, report.RunID, file.name)
		if err != nil && !errors.Is(err, errRunJSONTooLarge) {
			return nil, nil, err
		}
		if err == nil && bytes.HasPrefix(bytes.TrimSpace(data), []byte("{")) && json.Valid(data) {
			metrics = data
			break
		}
		if err == nil {
			err = errors.New("expected a JSON object")
		}
		slog.Warn("ignoring run metrics", "run", report.RunID, "file", name, "error", err)
	}

	indexed := make(map[string]bool, len(report.Artifacts))
	names := make(map[string]bool, len(report.Artifacts))
	for _, art := range report.Artifacts {
		if !fs.ValidPath(art.RelPath) || art.RelPath == "." {
			return nil, nil, fmt.Errorf("%w: invalid artifact path %q", domain.ErrInvalidArgument, art.RelPath)
		}
		remote := "out/" + art.RelPath
		local := collected[remote]
		if local.name != "" && (local.sha256 != art.SHA256 || local.size != art.SizeBytes) {
			return nil, nil, fmt.Errorf("%w: collected artifact %q differs from worker metadata", domain.ErrConflict, art.Name)
		}
		outputs = append(outputs, h.runOutput(node, report.RunID, art.Name, remote, art.SHA256, art.SizeBytes, local.name))
		indexed[remote], names[art.Name] = true, true
	}
	for _, remote := range slices.Sorted(maps.Keys(collected)) {
		file := collected[remote]
		if indexed[remote] {
			continue
		}
		name := strings.TrimPrefix(remote, "out/")
		if remote == "out/output.log" {
			name = remote
		}
		for names[name] {
			name = "out/" + name
		}
		outputs = append(outputs, h.runOutput(node, report.RunID, name, remote, file.sha256, file.size, file.name))
		names[name] = true
	}
	return outputs, metrics, nil
}

func (h *Hub) stageFile(ctx context.Context, root *os.Root, node domain.Node, runID, remote, local string, expected *domain.Artifact) (result collectedFile, resultErr error) {
	if err := root.MkdirAll(path.Dir(local), 0o700); err != nil {
		return collectedFile{}, err
	}
	temp := ".collect-" + domain.NewULID()
	file, err := root.OpenFile(temp, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return collectedFile{}, err
	}
	defer func() {
		if resultErr != nil {
			_ = root.Remove(temp)
		}
	}()
	digest := sha256.New()
	fetchErr := h.bulkTransfer(ctx, node, true, func(ctx context.Context, worker *workerConnection, progress func()) error {
		return worker.FetchRunFile(ctx, runID, remote, transferWriter{io.MultiWriter(file, digest), progress})
	})
	info, statErr := file.Stat()
	if err := errors.Join(fetchErr, statErr, file.Close()); err != nil {
		return collectedFile{}, fmt.Errorf("collect %s: %w", remote, err)
	}
	collected := collectedFile{temp: temp, name: local, sha256: fmt.Sprintf("%x", digest.Sum(nil)), size: info.Size()}
	if expected != nil {
		if err := verifyArtifactBytes(*expected, collected.sha256, collected.size); err != nil {
			return collectedFile{}, err
		}
	}
	return collected, nil
}

func withTransferProgress(ctx context.Context, timeout time.Duration, transfer func(context.Context, func()) error) error {
	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	start := time.Now()
	var last atomic.Int64
	// Store monotonic elapsed time. The timer only wakes at the earliest
	// possible expiry, even for a stream of small writes.
	var timerMu sync.Mutex
	var timer *time.Timer
	timerMu.Lock()
	timer = time.AfterFunc(timeout, func() {
		timerMu.Lock()
		defer timerMu.Unlock()
		if ctx.Err() != nil || timer == nil {
			return
		}
		if remaining := timeout - (time.Since(start) - time.Duration(last.Load())); remaining > 0 {
			timer.Reset(remaining)
			return
		}
		cancel(context.DeadlineExceeded)
	})
	timerMu.Unlock()
	err := transfer(ctx, func() { last.Store(int64(time.Since(start))) })
	timerMu.Lock()
	timer.Stop()
	timer = nil
	timerMu.Unlock()
	return errors.Join(err, context.Cause(ctx))
}

type transferWriter struct {
	io.Writer
	progress func()
}

func (w transferWriter) Write(p []byte) (int, error) {
	n, err := w.Writer.Write(p)
	if n > 0 {
		w.progress()
	}
	return n, err
}

type transferReader struct {
	io.Reader
	progress func()
}

func (r transferReader) Read(p []byte) (int, error) {
	n, err := r.Reader.Read(p)
	if n > 0 {
		r.progress()
	}
	return n, err
}

func (h *Hub) runOutput(node domain.Node, runID, name, remote, digest string, size int64, local string) store.RunOutput {
	output := store.RunOutput{Artifact: domain.Artifact{RunID: runID, Name: name, SHA256: digest, SizeBytes: size}, Locations: []domain.ArtifactLocation{{
		NodeID: node.ID, LocationKind: domain.ArtifactLocationKindWorker,
		AbsPath: filepath.Join(node.WorkRoot, "runs", runID, remote), State: domain.ArtifactLocationStatePresent,
	}}}
	if local != "" {
		output.Locations = append(output.Locations, domain.ArtifactLocation{
			LocationKind: domain.ArtifactLocationKindHub, AbsPath: filepath.Join(h.cfg.HubHome, "runs", runID, local), State: domain.ArtifactLocationStatePresent,
		})
	}
	return output
}
