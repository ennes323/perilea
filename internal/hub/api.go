package hub

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"syscall"
	"time"

	"github.com/ennes323/perilea/internal/domain"
	"github.com/ennes323/perilea/internal/gitstore"
	"github.com/ennes323/perilea/internal/store"
	"github.com/ennes323/perilea/internal/transport"
)

func (h *Hub) Health(context.Context) (transport.HubHealthResponse, error) {
	return transport.HubHealthResponse{
		Status: "ok", Version: h.cfg.Version, HubHome: h.cfg.HubHome, StartedAt: h.startedAt,
		Capabilities: []string{
			transport.CapabilityWorktreeRepoPath, transport.CapabilityLedgerLifecycle, transport.CapabilityArtifactProtection,
			transport.CapabilityMultiEvidenceConclude, transport.CapabilityScratchDAGPlans,
			transport.CapabilityPlanPriority, transport.CapabilityExternalInputs, transport.CapabilityArmStepResources,
			transport.CapabilityMetricDirections, transport.CapabilityLostForceRelease, transport.CapabilityRunOutputsGC,
		},
	}, nil
}

func (h *Hub) RegisterNode(ctx context.Context, req transport.RegisterNodeRequest) (domain.Node, error) {
	node, _, err := h.registerNode(ctx, req)
	return node, err
}

func (h *Hub) ListNodes(ctx context.Context) ([]domain.Node, error) {
	return h.store.ListNodes(ctx, false)
}

func validateOutputPath(p string) error {
	return transport.ValidateOutputPath(p)
}

func validateEnvMap(env map[string]string) error {
	for name, value := range env {
		if name == "" || strings.ContainsAny(name, "=\x00") || strings.ContainsRune(value, 0) {
			return fmt.Errorf("%w: invalid env variable %q", domain.ErrInvalidArgument, name)
		}
	}
	return nil
}

func (h *Hub) UpsertExperiment(ctx context.Context, req transport.UpsertExperimentRequest) (domain.Experiment, error) {
	e := req.Experiment
	if !filepath.IsAbs(e.RepoPath) {
		return domain.Experiment{}, fmt.Errorf("%w: repo_path must be absolute", domain.ErrInvalidArgument)
	}
	for i, d := range e.Config.Datasets {
		if !filepath.IsAbs(d.Path) {
			return domain.Experiment{}, fmt.Errorf("%w: datasets[%d].path must be absolute", domain.ErrInvalidArgument, i)
		}
	}
	for i, w := range e.Config.BaseWeights {
		if w.Path != "" && !filepath.IsAbs(w.Path) {
			return domain.Experiment{}, fmt.Errorf("%w: base_weights[%d].path must be absolute", domain.ErrInvalidArgument, i)
		}
	}
	if spec := e.Config.EnvSpec; spec != nil && spec.ProjectPath != "" {
		if !fs.ValidPath(spec.ProjectPath) || strings.ContainsAny(spec.ProjectPath, "\\\x00") {
			return domain.Experiment{}, fmt.Errorf("%w: invalid environment project path %q", domain.ErrInvalidArgument, spec.ProjectPath)
		}
	}
	if err := domain.ValidateDatasetNames(e.Config.Datasets); err != nil {
		return domain.Experiment{}, err
	}
	for _, rel := range e.Config.ResultFiles {
		if err := validateOutputPath(rel); err != nil {
			return domain.Experiment{}, err
		}
	}
	if err := validateEnvMap(e.Config.Env); err != nil {
		return domain.Experiment{}, err
	}
	// Identity, conclusion, and lifecycle fields are not upsert inputs; conclude owns the conclusion.
	// Workspace checks find workspaces through repo_path. The write lock keeps a workspace from
	// opening between this check and the write.
	h.lifecycleMu.Lock()
	defer h.lifecycleMu.Unlock()
	existing, err := h.writableExperiment(ctx, e.Name)
	switch {
	case err == nil && existing.RepoPath != e.RepoPath:
		if _, err := gitstore.VerifySameRepository(ctx, existing.RepoPath, e.RepoPath); err != nil {
			target := fmt.Sprintf("experiment %q to %s", existing.DisplayName(), e.RepoPath)
			if err := h.refuseOpenWorkspace(ctx, existing, target, "move", func(string) bool { return true }); err != nil {
				return domain.Experiment{}, err
			}
		}
	case err != nil && !errors.Is(err, domain.ErrNotFound):
		return domain.Experiment{}, err
	}
	saved, err := h.store.UpsertExperiment(ctx, domain.Experiment{Name: e.Name, Note: e.Note, RepoPath: e.RepoPath, Config: e.Config})
	if err == nil {
		for _, weight := range saved.Config.BaseWeights {
			if ext := filepath.Ext(weight.Path); ext != "" && !strings.HasSuffix(weight.Name, ext) {
				slog.Warn("base weight filename omits source extension; PERILEA_WEIGHTS_DIR uses the declared name verbatim", "experiment", saved.Name, "name", weight.Name, "extension", ext)
			}
		}
	}
	return saved, err
}

func (h *Hub) GetExperiment(ctx context.Context, nameOrID string) (domain.Experiment, error) {
	exp, err := h.store.GetExperimentByName(ctx, nameOrID)
	if errors.Is(err, domain.ErrNotFound) {
		return h.store.GetExperimentByID(ctx, nameOrID)
	}
	return exp, err
}

func snapshotRepoPath(ctx context.Context, base, requested string) (worktreeRoot, expectedCommonDir string, err error) {
	if requested == "" {
		return base, "", nil
	}
	id, err := gitstore.VerifySameRepository(ctx, base, requested)
	if err != nil {
		return "", "", err
	}
	return id.WorktreeRoot, id.GitCommonDir, nil
}

func (h *Hub) SnapshotVariant(ctx context.Context, req transport.SnapshotVariantRequest) (transport.SnapshotVariantResponse, error) {
	var response transport.SnapshotVariantResponse
	if req.FromRunID != "" && req.RepoPath != "" {
		return response, fmt.Errorf("%w: from-run cannot be combined with repo_path", domain.ErrInvalidArgument)
	}
	if req.ExperimentName == "" || req.VariantName == "" {
		return response, fmt.Errorf("%w: experiment and variant names are required", domain.ErrInvalidArgument)
	}
	if req.FromRunID != "" && (req.SourceRef != "" || req.CleanOnly) {
		return response, fmt.Errorf("%w: from-run cannot be combined with source-ref or clean-only", domain.ErrInvalidArgument)
	}

	h.lifecycleMu.RLock()
	defer h.lifecycleMu.RUnlock()
	exp, err := h.writableExperiment(ctx, req.ExperimentName)
	if err != nil {
		return response, err
	}
	sourceRepoPath, expectedCommonDir, err := snapshotRepoPath(ctx, exp.RepoPath, req.RepoPath)
	if err != nil {
		return response, err
	}
	// lifecycleMu keeps each current name on one variant, so the name keys the target.
	key := [2]string{exp.ID, req.VariantName}
	h.snapshotMu.Lock()
	lock := h.snapshots[key]
	if lock == nil {
		lock = &snapshotLock{}
		h.snapshots[key] = lock
	}
	lock.users++
	h.snapshotMu.Unlock()
	lock.Lock()
	defer func() {
		lock.Unlock()
		h.snapshotMu.Lock()
		lock.users--
		if lock.users == 0 {
			delete(h.snapshots, key)
		}
		h.snapshotMu.Unlock()
	}()
	existing, err := h.writableVariant(ctx, exp, req.VariantName)
	if err != nil && !errors.Is(err, domain.ErrNotFound) {
		return response, err
	}
	var parentID *string
	baseCommit := existing.SnapshotCommit
	if req.ParentVariantName != "" {
		parent, err := h.writableVariant(ctx, exp, req.ParentVariantName)
		if err != nil {
			return response, err
		}
		id := parent.ID
		parentID = &id
		if existing.ID == "" {
			baseCommit = parent.SnapshotCommit
		}
		// Reject a cycle before pinning the next immutable Git ref.
		for existing.ID != "" {
			if parent.ID == existing.ID {
				return response, fmt.Errorf("%w: parent variant creates a cycle", domain.ErrInvalidArgument)
			}
			if parent.ParentVariantID == "" {
				break
			}
			parent, err = h.store.GetVariantByID(ctx, parent.ParentVariantID)
			if err != nil {
				return response, err
			}
		}
	}

	// Publish the immutable ref only once SQLite has allocated the revision.
	// An interrupted pin must leave the staged object reachable for repair.
	ref := "refs/perilea/staging/" + domain.NewULID()
	var snapshot domain.SnapshotResult
	switch {
	case req.FromRunID != "":
		run, lookupErr := h.store.GetRunByID(ctx, req.FromRunID)
		if lookupErr != nil {
			return response, lookupErr
		}
		if run.ExperimentID != exp.ID {
			return response, fmt.Errorf("%w: run %s belongs to a different experiment", domain.ErrInvalidArgument, run.ID)
		}
		if run.Scope == domain.RunScopeScratch && run.CreatedByPlanID != "" {
			return response, fmt.Errorf("%w: cannot promote scratch DAG run %s", domain.ErrPrecondition, run.ID)
		}
		if run.Status != domain.RunStatusSucceeded && !req.AllowUnsuccessful {
			return response, fmt.Errorf("%w: run %s is %s, expected succeeded; use --allow-unsuccessful (allow_unsuccessful_run) to promote it", domain.ErrPrecondition, run.ID, run.Status)
		}
		snapshot, err = h.git.SnapshotRef(ctx, "", run.SnapshotCommit, ref)
		if err == nil {
			snapshot.SourceCommit, snapshot.SourceBranch = h.runSource(ctx, run, snapshot)
		}
	case req.SourceRef != "":
		snapshot, err = h.git.SnapshotRefInRepo(ctx, expectedCommonDir, sourceRepoPath, req.SourceRef, ref)
	default:
		snapshot, err = h.git.SnapshotWorktree(ctx, domain.SnapshotOptions{
			RepoPath: sourceRepoPath, ExpectedCommonDir: expectedCommonDir, GitRef: ref, CleanOnly: req.CleanOnly,
			MaxUntrackedFileBytes: req.MaxUntrackedFileBytes, MaxUntrackedTotalBytes: req.MaxUntrackedTotalBytes,
		})
	}
	if err != nil {
		return response, err
	}
	var note *string
	if req.Note != "" {
		note = &req.Note
	}

	// Finish the ledger/ref pair even if the HTTP client has gone away.
	ctx = context.WithoutCancel(ctx)
	keepStage := false
	defer func() {
		if !keepStage {
			if err := h.git.DeleteRef(ctx, ref); err != nil {
				slog.Warn("failed to remove variant staging ref", "ref", ref, "error", err)
			}
		}
	}()
	// A restored ledger may be behind the immutable refs. Only existing
	// variants already have a target ID before SQLite allocates the revision.
	if existing.ID != "" {
		next := domain.VariantGitRef(existing.ID, existing.Revision+1)
		if err := h.git.CheckVariantRef(ctx, next, snapshot.SnapshotCommit); err != nil {
			return response, err
		}
	}
	if baseCommit != "" {
		diff, err := h.git.DiffStat(ctx, baseCommit, snapshot.SnapshotCommit)
		if err != nil {
			return response, err
		}
		snapshot.DiffStat = diff
	}
	variant, rev, err := h.store.UpsertVariantSnapshot(ctx, store.UpsertVariantSnapshotParams{
		ExperimentID: exp.ID, Name: req.VariantName, ParentVariantID: parentID, Note: note,
		SnapshotCommit: snapshot.SnapshotCommit, CodeTreeHash: snapshot.CodeTreeHash,
		SourceBranch: snapshot.SourceBranch, SourceCommit: snapshot.SourceCommit,
	})
	if err != nil {
		// Retain the object if the commit outcome could not be determined.
		current, readErr := h.store.GetVariantByName(ctx, exp.ID, req.VariantName)
		keepStage = !errors.Is(readErr, domain.ErrNotFound) && (readErr != nil || current.Revision > existing.Revision)
		return response, err
	}
	if _, err := h.git.SnapshotRef(ctx, "", ref, rev.GitRef); err != nil {
		keepStage = true
		return response, fmt.Errorf("pin variant revision %s: %w", rev.GitRef, err)
	}
	snapshot.GitRef = rev.GitRef
	response = transport.SnapshotVariantResponse{Variant: variant, Revision: rev, Snapshot: snapshot, SourceCommit: rev.SourceCommit}
	if req.FromRunID == "" {
		response.SourceWorktree = snapshot.SourceWorktree
		if snapshot.SourceWorktree != "" {
			dirty := snapshot.Dirty
			response.Dirty = &dirty
		}
	}
	return response, nil
}

// Only standalone scratch runs are known to use a synthetic worktree commit.
// A formal snapshot can itself be an ordinary Git commit, including a merge.
func (h *Hub) runSource(ctx context.Context, run domain.Run, snapshot domain.SnapshotResult) (string, string) {
	if run.SnapshotCommit != snapshot.SnapshotCommit || run.CodeTreeHash != snapshot.CodeTreeHash {
		return "", ""
	}
	switch run.Scope {
	case domain.RunScopeScratch:
		if run.CreatedByPlanID == "" && run.VariantID == "" && run.VariantRevision == nil {
			return h.git.WorktreeSourceCommit(ctx, snapshot.SnapshotCommit), ""
		}
	case domain.RunScopeMatrix:
		if run.VariantID != "" && run.VariantRevision != nil && *run.VariantRevision > 0 {
			rev, err := h.store.GetVariantRevision(ctx, run.VariantID, *run.VariantRevision)
			if err == nil && rev.SnapshotCommit == run.SnapshotCommit && rev.CodeTreeHash == run.CodeTreeHash {
				return rev.SourceCommit, rev.SourceBranch
			}
		}
	}
	return "", ""
}

func (h *Hub) GetVariant(ctx context.Context, experimentName, variantName string) (domain.Variant, error) {
	exp, err := h.store.GetExperimentByName(ctx, experimentName)
	if err != nil {
		return domain.Variant{}, err
	}
	return h.store.GetVariantByName(ctx, exp.ID, variantName)
}

func (h *Hub) GetRun(ctx context.Context, runID string) (domain.Run, error) {
	return h.store.GetRunByID(ctx, runID)
}

func (h *Hub) CancelRun(ctx context.Context, runID string, req transport.CancelRequest) (domain.Run, error) {
	h.reconcileMu.Lock()
	defer h.reconcileMu.Unlock()
	if err := h.daemonCtx.Err(); err != nil {
		return domain.Run{}, err
	}
	op := h.beginCancelLocked(ctx, runID, req)
	run, err := h.waitOperationLocked(ctx, op)
	if err != nil {
		return run, err
	}
	return run, h.advancePlansLocked(ctx)
}

// A run owns one gate from assignment through the dispatch reply and any
// cancellation requested in the meantime. Redispatch cannot cross that gate.
type runOperation struct {
	ctx        context.Context
	stop       context.CancelFunc
	done       chan struct{}
	cancel     *transport.CancelRequest
	deliveries int // Concurrent deliveries share one operation and dispatch gate.
	lostReason *string
	run        domain.Run
	err        error
}

// The caller checks daemonCtx under reconcileMu before admission. Disconnects
// can stop waiting for a result, but cannot revoke a reserved cancellation.
func (h *Hub) registerOperationLocked(ctx context.Context, id string) *runOperation {
	state, stop := context.WithCancel(context.WithoutCancel(ctx))
	op := &runOperation{ctx: state, stop: stop, done: make(chan struct{})}
	h.inflightDispatch[id] = op
	return op
}

func (h *Hub) finishOperationLocked(id string, op *runOperation, run domain.Run, err error) {
	delete(h.inflightDispatch, id)
	op.run, op.err = run, err
	op.stop()
	close(op.done)
}

// beginCancelLocked requires h.reconcileMu.Lock.
// Reserve all plan cancellations before waiting.
func (h *Hub) beginCancelLocked(ctx context.Context, id string, req transport.CancelRequest) *runOperation {
	if op := h.inflightDispatch[id]; op != nil {
		if op.cancel == nil {
			op.cancel = &req
		} else if cancelGrace(req) < cancelGrace(*op.cancel) {
			op.cancel = &req
			// During dispatch the pending request is enough. Once delivery is
			// in flight the Worker needs another RPC to shorten its deadline.
			if op.deliveries > 0 {
				op.deliveries++
				go func() {
					h.reconcileMu.Lock()
					defer h.reconcileMu.Unlock()
					h.completeCancelLocked(op, id, &req)
				}()
			}
		}
		return op
	}
	op := h.registerOperationLocked(ctx, id)
	op.cancel = &req
	run, err := h.store.GetRunByID(op.ctx, id)
	if err != nil || run.Status.IsTerminal() || run.NodeID == "" {
		if err == nil && !run.Status.IsTerminal() {
			now := h.cfg.Clock().UTC()
			run, err = h.applyRunStateLocked(op.ctx, "", store.UpdateRunStateParams{
				RunID: id, Status: domain.RunStatusCancelled, StateSeq: max(run.LastStateSeq+1, 1), EndedAt: &now,
			}, "run_cancelled")
			h.kick()
		}
		h.finishOperationLocked(id, op, run, err)
		return op
	}
	go func() {
		h.reconcileMu.Lock()
		defer h.reconcileMu.Unlock()
		h.completeOperationLocked(op, run)
	}()
	return op
}

// waitOperationLocked requires h.reconcileMu.Lock.
// May temporarily release and reacquire h.reconcileMu during I/O.
func (h *Hub) waitOperationLocked(ctx context.Context, op *runOperation) (domain.Run, error) {
	// Wait for completion or cancellation without the lock. Closing op.done publishes
	// op.run and op.err. The deferred lock restores caller ownership on either path.
	h.reconcileMu.Unlock()
	defer h.reconcileMu.Lock()
	select {
	case <-op.done:
		return op.run, op.err
	case <-ctx.Done():
		return domain.Run{}, ctx.Err()
	}
}

// completeOperationLocked requires h.reconcileMu.Lock.
// May temporarily release and reacquire h.reconcileMu during I/O via deliverCancelLocked.
// Delivery survives the caller disconnecting.
func (h *Hub) completeOperationLocked(op *runOperation, run domain.Run) {
	if op.ctx.Err() != nil {
		return
	}
	if op.cancel == nil {
		h.finishOperationLocked(run.ID, op, run, nil)
		return
	}
	op.deliveries++
	h.completeCancelLocked(op, run.ID, op.cancel)
}

// completeCancelLocked requires reconcileMu. A superseded delivery can still
// confirm a terminal state, but only the latest request owns the delivery error.
func (h *Hub) completeCancelLocked(op *runOperation, id string, req *transport.CancelRequest) {
	if op.ctx.Err() != nil {
		return
	}
	current, err := h.deliverCancelLocked(op.ctx, id, *req, op.lostReason)
	if op.ctx.Err() != nil {
		return
	}
	if op.cancel == req {
		op.err = err
	}
	if current.ID != "" && !op.run.Status.IsTerminal() {
		op.run = current
	}
	op.deliveries--
	if op.deliveries != 0 {
		return
	}
	if op.run.Status.IsTerminal() {
		op.err = nil
	}
	if op.lostReason != nil && op.err == nil && !op.run.Status.IsTerminal() {
		op.run, op.err = h.markLostLocked(op.ctx, id, *op.lostReason)
	}
	h.dirtyPlans = true
	h.kick(op.run.NodeID)
	h.finishOperationLocked(id, op, op.run, op.err)
}

func cancelGrace(req transport.CancelRequest) time.Duration {
	if req.TimeoutSeconds <= 0 {
		return 30 * time.Second
	}
	const maxSeconds = int(24 * time.Hour / time.Second)
	return time.Duration(min(req.TimeoutSeconds, maxSeconds)) * time.Second
}

// deliverCancelLocked requires h.reconcileMu.Lock.
// May temporarily release and reacquire h.reconcileMu during I/O.
func (h *Hub) deliverCancelLocked(ctx context.Context, runID string, req transport.CancelRequest, lostReason *string) (domain.Run, error) {
	current, err := h.store.GetRunByID(ctx, runID)
	if err != nil || current.Status.IsTerminal() {
		return current, err
	}
	run := current
	node, err := h.store.GetNodeByID(ctx, run.NodeID)
	if err != nil {
		return run, err
	}
	worker, err := h.workerFor(ctx, node)
	if err != nil {
		return run, err
	}

	cancelTimeout := cancelGrace(req)
	workerTimeout := max(cancelTimeout+15*time.Second, 30*time.Second)

	// Release for the cancel slot, RPC and failure eviction. On return, handle
	// mark-lost and not-found cases, check errors and RunID, then apply a terminal
	// reply via applyWorkerReplyLocked or reload the run for a nonterminal reply.
	h.reconcileMu.Unlock()
	select {
	case h.cancelSlots <- struct{}{}:
	case <-ctx.Done():
		h.reconcileMu.Lock()
		return run, ctx.Err()
	}
	workerCtx, cancel := context.WithTimeout(ctx, workerTimeout)
	var response transport.CancelResponse
	if err = workerCtx.Err(); err == nil {
		response, err = worker.Cancel(workerCtx, runID, req)
	}
	h.workerRPCFailed(workerCtx, node, worker, err)
	cancel()
	<-h.cancelSlots
	h.reconcileMu.Lock()
	if ctx.Err() != nil {
		return run, ctx.Err()
	}
	if lostReason != nil && errors.Is(err, domain.ErrNotFound) {
		return run, nil
	}
	if errors.Is(err, domain.ErrNotFound) && run.Status == domain.RunStatusAssigned {
		now := h.cfg.Clock().UTC()
		return h.applyRunStateLocked(ctx, node.ID, store.UpdateRunStateParams{
			RunID: runID, Status: domain.RunStatusCancelled, StateSeq: max(run.LastStateSeq+1, 1),
			EndedAt: &now, FailureReason: "cancelled before worker start",
		}, "run_cancelled")
	}
	if err != nil {
		return run, err
	}
	if response.RunID != runID {
		return run, fmt.Errorf("%w: cancel response run ID %q does not match %s", domain.ErrConflict, response.RunID, runID)
	}

	if lostReason != nil {
		// On confirmed exit, keep the requested status and reason
		// without creating an unresolved ownership marker.
		if workerConfirmedExit(response.Status) && response.StateSeq > 0 {
			now := h.cfg.Clock().UTC()
			return h.applyRunStateLocked(ctx, node.ID, store.UpdateRunStateParams{
				RunID: runID, Status: domain.RunStatusLost, StateSeq: response.StateSeq, EndedAt: &now, FailureReason: *lostReason,
			}, "run_lost")
		}
		return run, nil
	}
	if response.Status.IsTerminal() {
		return h.applyWorkerReplyLocked(ctx, node, worker, store.UpdateRunStateParams{
			RunID: runID, Status: response.Status, StateSeq: response.StateSeq,
		})
	}
	return h.store.GetRunByID(ctx, runID)
}

func (h *Hub) GetRunLogs(ctx context.Context, runID string, req transport.LogsTailRequest) (transport.LogsTailResponse, error) {
	response := transport.LogsTailResponse{RunID: runID, Lines: []string{}}
	run, err := h.store.GetRunByID(ctx, runID)
	if err != nil {
		return response, err
	}
	response.RunStatus = run.Status
	if req.AfterOffset < 0 {
		return response, fmt.Errorf("%w: log offset must be nonnegative", domain.ErrInvalidArgument)
	}
	if req.TailLines < 0 {
		return response, fmt.Errorf("%w: tail line count must be nonnegative", domain.ErrInvalidArgument)
	}

	file, err := os.Open(filepath.Join(h.cfg.HubHome, "runs", run.ID, "output.log"))
	if errors.Is(err, os.ErrNotExist) {
		if run.NodeID == "" {
			return response, nil
		}
		node, err := h.store.GetNodeByID(ctx, run.NodeID)
		if err != nil {
			return response, err
		}
		worker, err := h.workerFor(ctx, node)
		if err != nil {
			return response, err
		}
		reply, err := worker.LogsTail(ctx, runID, req)
		h.workerRPCFailed(ctx, node, worker, err)
		reply.RunStatus = run.Status
		return reply, err
	}
	if err != nil {
		return response, err
	}
	defer file.Close()

	var pattern *regexp.Regexp
	if req.Grep != "" {
		pattern, err = regexp.Compile(req.Grep)
		if err != nil {
			return response, fmt.Errorf("%w: invalid log search: %v", domain.ErrInvalidArgument, err)
		}
	}
	if req.TailLines == 0 {
		req.TailLines = 100
	}
	info, err := file.Stat()
	if err != nil {
		return response, err
	}
	end := info.Size()
	response.TotalBytes = end
	floor := req.AfterOffset
	if floor > end {
		floor = 0
	}
	if floor == end {
		return response, nil
	}
	if floor > 0 {
		var pair [2]byte
		if _, err := file.ReadAt(pair[:], floor-1); err != nil {
			return response, err
		}
		if pair[0] != '\n' && pair[1] == '\n' {
			floor++
		}
	}
	// Walk backwards even for grep. Only copy matching lines and fragments spanning blocks.
	const chunk = 64 << 10
	buf := make([]byte, min(int64(chunk), end-floor))
	var fragments [][]byte
	emit := func(line []byte, offset int64) {
		if len(fragments) > 0 {
			joined := slices.Clone(line)
			for i := len(fragments) - 1; i >= 0; i-- {
				joined = append(joined, fragments[i]...)
			}
			line = joined
			fragments = nil
		}
		line = bytes.TrimSuffix(line, []byte{'\r'})
		if pattern == nil || pattern.Match(line) {
			response.Lines = append(response.Lines, string(line))
			response.LineOffsets = append(response.LineOffsets, offset)
		}
	}
	for end > floor && len(response.Lines) < req.TailLines {
		if err := ctx.Err(); err != nil {
			return response, err
		}
		start := max(floor, end-chunk)
		block := buf[:end-start]
		if _, err := file.ReadAt(block, start); err != nil {
			return response, err
		}
		for len(response.Lines) < req.TailLines {
			i := bytes.LastIndexByte(block, '\n')
			if i < 0 {
				break
			}
			offset := start + int64(i) + 1
			if offset != response.TotalBytes {
				emit(block[i+1:], offset)
			}
			block = block[:i]
		}
		if len(response.Lines) < req.TailLines {
			if start == floor {
				emit(block, start)
			} else if len(block) > 0 {
				fragments = append(fragments, slices.Clone(block))
			}
		}
		end = start
	}
	slices.Reverse(response.Lines)
	slices.Reverse(response.LineOffsets)
	return response, nil
}

// Result copies share a directory with control files. Only a registered Hub
// copy paired with its producer's out/ path is a result. A retired Worker
// location still identifies the original path.
func (h *Hub) collectedResults(ctx context.Context, run domain.Run) ([]string, error) {
	locations, err := h.store.ListArtifactLocationsByRun(ctx, run.ID)
	if err != nil {
		return nil, err
	}
	prefix := "/runs/" + run.ID + "/out/"
	var files []string
	for _, copies := range locations {
		for _, loc := range copies {
			if loc.LocationKind != domain.ArtifactLocationKindWorker || loc.NodeID != run.NodeID {
				continue
			}
			_, rel, ok := strings.Cut(filepath.ToSlash(loc.AbsPath), prefix)
			if !ok || transport.ValidateOutputPath(rel) != nil {
				continue
			}
			local := filepath.Join(h.cfg.HubHome, "runs", run.ID, collectedResultPath(rel))
			if slices.ContainsFunc(copies, func(c domain.ArtifactLocation) bool {
				return c.LocationKind == domain.ArtifactLocationKindHub && c.State == domain.ArtifactLocationStatePresent && c.AbsPath == local
			}) {
				files = append(files, rel)
			}
		}
	}
	slices.Sort(files)
	return slices.Compact(files), nil
}

// Pin each component separately so even an in-root symlink cannot redirect
// traversal to another run or to a control file.
func openPinnedDirectory(root *os.Root, name string) (*os.Root, error) {
	before, err := root.Lstat(name)
	if err != nil {
		return nil, err
	}
	if !before.IsDir() {
		return nil, fmt.Errorf("%w: %q is not a directory", domain.ErrInvalidArgument, name)
	}
	dir, err := root.OpenRoot(name)
	if err != nil {
		return nil, err
	}
	after, err := dir.Stat(".")
	if err == nil && os.SameFile(before, after) {
		return dir, nil
	}
	dir.Close()
	if err != nil {
		return nil, err
	}
	return nil, fmt.Errorf("%w: directory %q changed", domain.ErrConflict, name)
}

func openRunRoot(home, id string) (*os.Root, error) {
	if !filepath.IsLocal(id) || filepath.Base(id) != id || id == "." {
		return nil, domain.ErrInvalidArgument
	}
	root, err := os.OpenRoot(home)
	if err != nil {
		return nil, err
	}
	defer root.Close()
	runs, err := openPinnedDirectory(root, "runs")
	if err != nil {
		return nil, err
	}
	defer runs.Close()
	return openPinnedDirectory(runs, id)
}

func openPinnedFile(root *os.Root, path string) (*os.File, os.FileInfo, error) {
	if dir, rest, nested := strings.Cut(path, "/"); nested {
		sub, err := openPinnedDirectory(root, dir)
		if err != nil {
			return nil, nil, err
		}
		defer sub.Close()
		return openPinnedFile(sub, rest)
	}
	before, err := root.Lstat(path)
	if err != nil {
		return nil, nil, err
	}
	if !before.Mode().IsRegular() {
		return nil, nil, fmt.Errorf("%w: %q is not a regular file", domain.ErrInvalidArgument, path)
	}
	file, err := root.OpenFile(path, os.O_RDONLY|syscall.O_NONBLOCK, 0)
	if err != nil {
		return nil, nil, err
	}
	info, err := file.Stat()
	if err == nil && info.Mode().IsRegular() && os.SameFile(before, info) {
		return file, info, nil
	}
	file.Close()
	if err != nil {
		return nil, nil, err
	}
	return nil, nil, fmt.Errorf("%w: file %q changed", domain.ErrConflict, path)
}

func (h *Hub) outputReader(ctx context.Context, run domain.Run) (domain.Node, *workerConnection, transport.RunOutputReader, error) {
	node, err := h.store.GetNodeByID(ctx, run.NodeID)
	if err != nil {
		return domain.Node{}, nil, nil, err
	}
	worker, err := h.workerFor(ctx, node)
	if err != nil {
		return node, nil, nil, err
	}
	reader, ok := worker.WorkerRPC.(transport.RunOutputReader)
	if !ok {
		return node, worker, nil, fmt.Errorf("%w: the Worker does not support live output inspection; upgrade the Worker", domain.ErrPrecondition)
	}
	return node, worker, reader, nil
}

func (h *Hub) ListRunOutputs(ctx context.Context, runID string) (transport.RunOutputsListResponse, error) {
	resp := transport.RunOutputsListResponse{RunID: runID, Source: "hub", NonEvidence: true, Files: []string{}}
	run, err := h.store.GetRunByID(ctx, runID)
	if err != nil {
		return resp, err
	}
	files, err := h.collectedResults(ctx, run)
	if err != nil {
		return resp, err
	}
	if len(files) > 0 {
		root, err := openRunRoot(h.cfg.HubHome, runID)
		if err == nil {
			defer root.Close()
			for _, rel := range files {
				if err := ctx.Err(); err != nil {
					return resp, err
				}
				f, _, err := openPinnedFile(root, collectedResultPath(rel))
				if err != nil {
					if !errors.Is(err, os.ErrNotExist) {
						if len(resp.Warnings) >= transport.MaxOutputListEntries {
							resp.Truncated = true
							break
						}
						resp.Warnings = append(resp.Warnings, fmt.Sprintf("skipping %q: %v", rel, err))
					}
					continue
				}
				f.Close()
				if len(resp.Files) >= transport.MaxOutputListEntries {
					resp.Truncated = true
					break
				}
				resp.Files = append(resp.Files, rel)
			}
		} else if !errors.Is(err, os.ErrNotExist) {
			resp.Warnings = append(resp.Warnings, err.Error())
		}
	}
	if run.NodeID == "" {
		return resp, nil
	}
	probe, cancel := context.WithTimeout(ctx, h.cfg.ProbeTimeout)
	defer cancel()
	node, conn, reader, err := h.outputReader(probe, run)
	var live transport.RunOutputsListResponse
	if err == nil {
		live, err = reader.ListRunOutputs(probe, runID)
		if err != nil {
			h.workerRPCFailed(probe, node, conn, err)
		}
	}
	if err != nil {
		if len(resp.Files) > 0 {
			warning := fmt.Sprintf("live worker output listing unavailable: %v", err)
			if len(resp.Warnings) < transport.MaxOutputListEntries {
				resp.Warnings = append(resp.Warnings, warning)
			} else {
				resp.Truncated = true
			}
			return resp, ctx.Err()
		}
		return resp, err
	}
	if len(resp.Files) == 0 {
		resp.Source = "worker"
	}
	resp.Files = append(resp.Files, live.Files...)
	slices.Sort(resp.Files)
	resp.Files = slices.Compact(resp.Files)
	resp.Warnings = append(resp.Warnings, live.Warnings...)
	const limit = transport.MaxOutputListEntries
	resp.Truncated = resp.Truncated || live.Truncated || len(resp.Files) > limit || len(resp.Warnings) > limit
	resp.Files = resp.Files[:min(len(resp.Files), limit)]
	resp.Warnings = resp.Warnings[:min(len(resp.Warnings), limit)]
	return resp, nil
}

func (h *Hub) TailRunOutput(ctx context.Context, runID string, req transport.RunOutputTailRequest) (transport.RunOutputTailResponse, error) {
	var resp transport.RunOutputTailResponse
	run, err := h.store.GetRunByID(ctx, runID)
	if err != nil {
		return resp, err
	}
	if err := req.Validate(); err != nil {
		return resp, err
	}
	files, err := h.collectedResults(ctx, run)
	if err != nil {
		return resp, err
	}
	if _, found := slices.BinarySearch(files, req.Path); found {
		root, err := openRunRoot(h.cfg.HubHome, runID)
		if err == nil {
			defer root.Close()
			var file *os.File
			var info os.FileInfo
			file, info, err = openPinnedFile(root, collectedResultPath(req.Path))
			if err == nil {
				defer file.Close()
				resp, err = transport.ReadOutputTail(file, info.Size(), req)
				resp.RunID, resp.Source = runID, "hub"
				return resp, err
			}
		}
		if !errors.Is(err, os.ErrNotExist) {
			return resp, err
		}
	}
	if run.NodeID == "" {
		return resp, fmt.Errorf("%w: file %q", domain.ErrNotFound, req.Path)
	}
	node, conn, reader, err := h.outputReader(ctx, run)
	if err != nil {
		return resp, err
	}
	resp, err = reader.TailRunOutput(ctx, runID, req)
	if err != nil {
		h.workerRPCFailed(ctx, node, conn, err)
	}
	resp.RunID, resp.Source, resp.NonEvidence = runID, "worker", true
	return resp, err
}
