package hub

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"strings"
	"sync"
	"time"

	"github.com/ennes323/perilea/internal/domain"
	"github.com/ennes323/perilea/internal/scheduler"
	"github.com/ennes323/perilea/internal/store"
	"github.com/ennes323/perilea/internal/transport"
)

func (h *Hub) ControlPlan(ctx context.Context, req transport.ControlPlanRequest) (transport.ControlPlanResponse, error) {
	if req.ForceRelease && req.Action != transport.ControlActionMarkLost {
		return transport.ControlPlanResponse{}, fmt.Errorf("%w: force_release requires mark_lost", domain.ErrInvalidArgument)
	}
	if req.Action == transport.ControlActionRetry {
		return h.retryPlanRun(ctx, req)
	}
	h.reconcileMu.Lock()
	defer h.reconcileMu.Unlock()
	var response transport.ControlPlanResponse
	if err := h.daemonCtx.Err(); err != nil {
		return response, err
	}
	switch req.Action {
	case transport.ControlActionPause, transport.ControlActionResume:
		plan, err := h.store.GetPlanByID(ctx, req.PlanID)
		if err != nil {
			return response, err
		}
		from, to := domain.PlanStatusActive, domain.PlanStatusPaused
		eventType := "plan_paused"
		if req.Action == transport.ControlActionResume {
			from, to, eventType = to, from, "plan_resumed"
		}
		if plan.Status != from && plan.Status != to {
			return response, fmt.Errorf("%w: cannot %s plan %s in status %s", domain.ErrConflict, req.Action, plan.ID, plan.Status)
		}
		if plan.Status == from {
			h.workspaceGate.RLock()
			plan, err = h.transitionPlanLocked(ctx, plan.ID, to, eventType)
			h.workspaceGate.RUnlock()
			if err != nil {
				return response, err
			}
		}
		if req.Action == transport.ControlActionResume {
			scheduleErr := h.scheduleRequestLocked(ctx)
			if h.daemonCtx.Err() != nil {
				return transport.ControlPlanResponse{Plan: &plan}, errors.Join(scheduleErr, h.daemonCtx.Err())
			}
			plan, err = h.store.GetPlanByID(context.WithoutCancel(ctx), plan.ID)
			return transport.ControlPlanResponse{Plan: &plan}, errors.Join(scheduleErr, err)
		}
		return transport.ControlPlanResponse{Plan: &plan}, nil

	case transport.ControlActionCancel:
		cancelReq := transport.CancelRequest{TimeoutSeconds: req.TimeoutSeconds}
		if req.PlanID != "" {
			// Persist the plan decision and reserve every delivery even if
			// the HTTP client disconnects before the first ledger read.
			ctx = context.WithoutCancel(ctx)
			plan, err := h.store.GetPlanByID(ctx, req.PlanID)
			if err != nil {
				return response, err
			}
			var runs []string
			var cancelErr error
			switch {
			case plan.Status == domain.PlanStatusCancelled:
				// A previous call may have committed the plan before a Worker disconnected.
				runs, err = h.store.PendingPlanCancellations(ctx, plan.ID)
			case planTerminal(plan.Status):
				return transport.ControlPlanResponse{Plan: &plan}, nil
			default:
				h.workspaceGate.RLock()
				plan, runs, _, err = h.store.CancelPlanAndFindUnreferencedRunsWithEvent(ctx, plan.ID, h.transitionEvent("plan_cancelled"))
				h.workspaceGate.RUnlock()
				if err == nil {
					h.notifyPlan(plan)
				}
			}
			if err != nil {
				return response, err
			}
			response.Plan = &plan
			ops := make([]*runOperation, len(runs))
			for i, id := range runs {
				ops[i] = h.beginCancelLocked(ctx, id, cancelReq)
			}
			for i, id := range runs {
				if _, err := h.waitOperationLocked(ctx, ops[i]); err != nil {
					cancelErr = errors.Join(cancelErr, err)
					continue
				}
				response.CancelledRunIDs = append(response.CancelledRunIDs, id)
			}
			h.kick()
			return response, cancelErr
		}
		if req.RunID == "" {
			return response, fmt.Errorf("%w: a plan or run ID is required", domain.ErrInvalidArgument)
		}
		run, err := h.waitOperationLocked(ctx, h.beginCancelLocked(ctx, req.RunID, cancelReq))
		if err == nil {
			err = h.advancePlansLocked(ctx)
		}
		return transport.ControlPlanResponse{Run: &run}, err

	case transport.ControlActionMarkLost:
		if req.ForceRelease {
			run, err := h.store.GetRunByID(ctx, req.RunID)
			if err != nil {
				return response, err
			}
			if run.Status != domain.RunStatusLost || run.NodeID == "" {
				return response, fmt.Errorf("%w: force_release requires a lost run with a node", domain.ErrConflict)
			}
			if err := h.releaseLostLocked(ctx, run, true, req.Reason); err != nil {
				return response, err
			}
			return transport.ControlPlanResponse{Run: &run}, nil
		}
		if op := h.inflightDispatch[req.RunID]; op != nil {
			if op.cancel == nil {
				op.lostReason = &req.Reason
				op.cancel = &transport.CancelRequest{}
			}
			run, err := h.waitOperationLocked(ctx, op)
			if err != nil {
				return response, err
			}
			if h.daemonCtx.Err() != nil {
				return transport.ControlPlanResponse{Run: &run}, h.daemonCtx.Err()
			}
			if run.Status == domain.RunStatusLost {
				return transport.ControlPlanResponse{Run: &run}, h.advancePlansLocked(ctx)
			}
		}
		run, err := h.markLostLocked(ctx, req.RunID, req.Reason)
		if err != nil {
			return response, err
		}
		return transport.ControlPlanResponse{Run: &run}, h.advancePlansLocked(ctx)
	}
	return response, fmt.Errorf("%w: unknown plan control action %q", domain.ErrInvalidArgument, req.Action)
}

// Serialized with placement and node management by reconcileMu. The event
// releases ownership without changing the immutable terminal run or its reason.
func (h *Hub) releaseLostLocked(ctx context.Context, run domain.Run, forced bool, reason string) error {
	held, err := h.store.HasLostReservation(ctx, run.ID)
	if err != nil || !held {
		return err
	}
	payload, err := json.Marshal(map[string]any{"node_id": run.NodeID, "force_release": forced, "reason": reason})
	if err != nil {
		return err
	}
	if err := h.appendEvent(ctx, store.LostReleaseEvent, run, payload); err != nil {
		return err
	}
	h.kick()
	return nil
}

// markLostLocked requires h.reconcileMu.Lock.
func (h *Hub) markLostLocked(ctx context.Context, id, reason string) (domain.Run, error) {
	h.workspaceGate.RLock()
	defer h.workspaceGate.RUnlock()
	now := h.cfg.Clock().UTC()
	run, _, err := h.store.MarkRunLostWithEvent(ctx, id, reason, now, domain.Event{TS: now, Type: "run_lost"})
	if err == nil {
		h.forgetTerminalRunLocked(id)
		h.dirtyPlans = true
		h.notifyEvents(run)
		h.kick(run.NodeID)
	}
	return run, err
}

// retryPlanRun holds no lock while a dispatch of the run is in flight, because a local
// dispatch has no deadline. It resolves the request again after each wait.
func (h *Hub) retryPlanRun(ctx context.Context, req transport.ControlPlanRequest) (transport.ControlPlanResponse, error) {
	failed := make(map[string]error)
	retryCtx := context.WithValue(ctx, checkpointFailuresKey{}, failed)
	for {
		h.lifecycleMu.RLock()
		h.reconcileMu.Lock()
		h.workspaceGate.RLock()
		ledgerWritten := sync.OnceFunc(func() {
			h.workspaceGate.RUnlock()
			h.lifecycleMu.RUnlock()
		})
		response, op, err := h.tryRetryPlanRunLocked(retryCtx, req, ledgerWritten)
		// Drop all three locks before waiting for completion or cancellation. On success
		// the loop reacquires them in order and tryRetryPlanRunLocked resolves the
		// run, slot, plan and in-flight operation again.
		ledgerWritten()
		h.reconcileMu.Unlock()
		var pending *checkpointRead
		if errors.As(err, &pending) {
			if readErr := h.readCheckpoint(ctx, pending); readErr != nil {
				if ctx.Err() != nil {
					return response, ctx.Err()
				}
				failed[pending.path] = readErr
			}
			// Re-resolve the request and retry budget after hashing without locks.
			continue
		}
		if op == nil {
			return response, err
		}
		select {
		case <-op.done:
			if op.err != nil {
				return response, op.err
			}
		case <-ctx.Done():
			return response, ctx.Err()
		}
	}
}

// tryRetryPlanRunLocked requires h.reconcileMu.Lock (and may temporarily release
// and reacquire it during I/O via scheduleRequestLocked). It returns the in-flight
// dispatch of the run instead of waiting for it. The caller holds lifecycleMu
// for reading, reconcileMu, and workspaceGate. ledgerWritten releases
// workspaceGate and lifecycleMu before scheduling.
func (h *Hub) tryRetryPlanRunLocked(ctx context.Context, req transport.ControlPlanRequest, ledgerWritten func()) (transport.ControlPlanResponse, *runOperation, error) {
	var response transport.ControlPlanResponse
	if err := h.daemonCtx.Err(); err != nil {
		return response, nil, err
	}
	var slot domain.PlanSlot
	var err error
	runID := req.RunID
	if req.SlotID != "" {
		slot, err = h.store.GetPlanSlotByID(ctx, req.SlotID)
		if err != nil {
			return response, nil, err
		}
		if runID == "" {
			runID = slot.CurrentRunID
		}
	}
	if runID == "" {
		return response, nil, fmt.Errorf("%w: retry requires a bound run", domain.ErrInvalidArgument)
	}
	if op := h.inflightDispatch[runID]; op != nil {
		return response, op, nil
	}
	old, err := h.store.GetRunByID(ctx, runID)
	if err != nil {
		return response, nil, err
	}
	// A replay by run ID alone must not move another plan's lagging slot.
	if slot.ID == "" && (old.SupersededBy == "" || req.PlanID != "") {
		slots, err := h.store.ListSlotsByRunID(ctx, runID)
		if err != nil {
			return response, nil, err
		}
		for _, candidate := range slots {
			if req.PlanID != "" && candidate.PlanID != req.PlanID {
				continue
			}
			if slot.ID == "" || candidate.PlanID == old.CreatedByPlanID {
				slot = candidate
			}
		}
	}
	// Check the current bindings once. A qualified replay may name any
	// ancestor, but always returns the first replacement.
	if old.SupersededBy != "" && slot.CurrentRunID != old.ID {
		bindings := make(map[string]bool)
		switch {
		case slot.ID != "":
			if req.PlanID == "" || req.PlanID == slot.PlanID {
				bindings[slot.CurrentRunID] = true
			}
		case req.PlanID != "":
			slots, err := h.store.ListPlanSlots(ctx, req.PlanID)
			if err != nil {
				return response, nil, err
			}
			for _, s := range slots {
				bindings[s.CurrentRunID] = true
			}
		default:
			bindings[old.SupersededBy] = true
		}
		seen := map[string]bool{old.ID: true}
		for id := old.SupersededBy; id != "" && !seen[id]; {
			if bindings[id] {
				first, err := h.store.GetRunByID(ctx, old.SupersededBy)
				if err != nil {
					return response, nil, err
				}
				return transport.ControlPlanResponse{Run: &first}, nil, nil
			}
			seen[id] = true
			next, err := h.store.GetRunByID(ctx, id)
			if err != nil {
				return response, nil, err
			}
			id = next.SupersededBy
		}
	}
	if req.PlanID != "" && req.PlanID != slot.PlanID {
		return response, nil, fmt.Errorf("%w: run %s does not belong to plan %s", domain.ErrInvalidArgument, runID, req.PlanID)
	}
	if slot.ID != "" && slot.CurrentRunID != old.ID {
		return response, nil, fmt.Errorf("%w: run %s is no longer bound to slot %s", domain.ErrConflict, old.ID, slot.ID)
	}
	if !old.Status.IsTerminal() && old.RetryOfRunID != "" {
		return transport.ControlPlanResponse{Run: &old}, nil, nil
	}
	if old.Status == domain.RunStatusSucceeded {
		return response, nil, fmt.Errorf("%w: run %s already succeeded", domain.ErrConflict, old.ID)
	}

	var reopened []string
	var saved domain.SavedPlanSpec
	variantIDs := map[string]bool{old.VariantID: true, old.BaseVariantID: true}
	if slot.ID != "" {
		plan, err := h.store.GetPlanByID(ctx, slot.PlanID)
		if err != nil {
			return response, nil, err
		}
		slots, err := h.store.ListPlanSlots(ctx, plan.ID)
		if err != nil {
			return response, nil, err
		}
		// With one slot, cancelling the run and cancelling the plan have the same target.
		if plan.Status == domain.PlanStatusCancelled && len(slots) > 1 {
			return response, nil, fmt.Errorf("%w: plan %s is cancelled", domain.ErrConflict, plan.ID)
		}
		deps, err := h.store.ListPlanSlotDeps(ctx, plan.ID)
		if err != nil {
			return response, nil, err
		}
		reopened = scheduler.ReopenForRetry(slots, deps, slot.ID)
		// A plan-scope run has no variant, and a retry can reopen other slots. An active plan never
		// uses an archived variant, so the retry checks every variant of the plan's slots and step code.
		saved, err = decodeSavedPlanSpec(plan)
		if err != nil {
			return response, nil, err
		}
		for id := range saved.Variants {
			variantIDs[id] = true
		}
		for _, s := range slots {
			variantIDs[s.VariantID] = true
		}
		for _, code := range saved.StepCode {
			if code.Key != "code" {
				variantIDs[code.Key] = true
			}
		}
	}
	exp, err := h.store.GetExperimentByID(ctx, old.ExperimentID)
	if err != nil {
		return response, nil, err
	}
	if err := refuseArchived("experiment", exp.DisplayName(), exp.ArchivedAt); err != nil {
		return response, nil, err
	}
	for id := range variantIDs {
		if id == "" {
			continue
		}
		variant, err := h.store.GetVariantByID(ctx, id)
		if err != nil {
			return response, nil, err
		}
		if err := refuseArchived("variant", variant.DisplayName(), variant.ArchivedAt); err != nil {
			return response, nil, err
		}
	}
	var run domain.Run
	if slot.ID != "" {
		run, err = h.retrySlotLocked(ctx, old, slot, saved, reopened, false)
		if errors.Is(err, store.ErrExternalInput) {
			_, blockErr := h.blockPlanSlotLocked(ctx, slot, err)
			err = errors.Join(err, blockErr)
		}
	} else {
		run, err = h.freshRetryLocked(ctx, old, slot, nil)
	}
	if err != nil {
		return response, nil, err
	}
	ledgerWritten()
	scheduleErr := h.scheduleRequestLocked(ctx)
	if h.daemonCtx.Err() != nil {
		return transport.ControlPlanResponse{Run: &run, ReopenedSlotIDs: reopened}, nil, errors.Join(scheduleErr, h.daemonCtx.Err())
	}
	current, err := h.store.GetRunByID(context.WithoutCancel(ctx), run.ID)
	return transport.ControlPlanResponse{Run: &current, ReopenedSlotIDs: reopened}, nil, errors.Join(scheduleErr, err)
}

var errRetryInputMissing = fmt.Errorf("%w: retry input has no present copies", domain.ErrNotFound)
var errRetryDeferred = errors.New("waiting for cancellation")
var errRetryBudget = errors.New("retry budget exhausted")

// retrySlotLocked follows supersession under reconcileMu. The Store checks
// both the original slot binding and the final link in the same transaction.
func (h *Hub) retrySlotLocked(ctx context.Context, old domain.Run, slot domain.PlanSlot, spec domain.SavedPlanSpec, reopened []string, automatic bool) (domain.Run, error) {
	tip := old
	seen := make(map[string]bool)
	for tip.SupersededBy != "" {
		if automatic && tip.Attempt > spec.Scheduling.MaxRetries {
			return domain.Run{}, errRetryBudget
		}
		if seen[tip.ID] {
			return domain.Run{}, fmt.Errorf("%w: cyclic retry chain at %s", domain.ErrConflict, tip.ID)
		}
		seen[tip.ID] = true
		old = tip
		next, err := h.store.GetRunByID(ctx, old.SupersededBy)
		if err != nil {
			return domain.Run{}, err
		}
		tip = next
	}
	unsuccessful := tip.Status.IsTerminal() && tip.Status != domain.RunStatusSucceeded
	if unsuccessful && (!automatic || tip.Status == domain.RunStatusFailed) {
		if automatic && tip.Attempt > spec.Scheduling.MaxRetries {
			return domain.Run{}, errRetryBudget
		}
		step, err := domain.EffectiveStep(spec, slot)
		if err != nil {
			return domain.Run{}, err
		}
		if err := validateSavedOutputs(step); err != nil {
			return domain.Run{}, err
		}
		// A live attempt, an exhausted budget and an existing replacement
		// must never be blocked by an input check for a fresh retry.
		if _, err := h.verifyExternalInputs(ctx, tip.ExperimentID, spec, step); err != nil {
			return domain.Run{}, err
		}
		// Only the new attempt takes the requesting slot's resolved priority.
		tip.GPUMemoryMiB = step.GPUMemoryMiB
		if step.Priority != nil {
			tip.Priority = step.RunPriority()
		}
		return h.freshRetryLocked(ctx, tip, slot, reopened)
	}
	if tip.ID == slot.CurrentRunID {
		return domain.Run{}, fmt.Errorf("%w: run %s is %s", domain.ErrConflict, tip.ID, tip.Status)
	}
	if !tip.Status.IsTerminal() {
		if err := h.checkRetryCancellationLocked(ctx, tip.ID); err != nil {
			if automatic && errors.Is(err, domain.ErrConflict) {
				return domain.Run{}, errRetryDeferred
			}
			return domain.Run{}, err
		}
	}
	// Attach lost, cancelled and blocked tips for the next DAG pass.
	// Only active work and successful outputs need a reuse check.
	if !unsuccessful {
		step, err := domain.EffectiveStep(spec, slot)
		if err != nil {
			return domain.Run{}, err
		}
		ok, err := h.canReusePlanRun(ctx, spec, step, tip)
		if err == nil && !ok {
			err = fmt.Errorf("%w: run %s does not satisfy GPU or output requirements for %q", domain.ErrConflict, tip.ID, step.Name)
		}
		if automatic && errors.Is(err, domain.ErrConflict) {
			_, err = h.blockPlanSlotLocked(ctx, slot, err)
			return domain.Run{}, err
		}
		if err != nil {
			return domain.Run{}, err
		}
	}
	result, err := h.store.CommitRetry(ctx, store.CommitRetryParams{
		OldRunID: old.ID, RetryRunID: tip.ID, SlotID: slot.ID,
		SlotExpectedRunID: slot.CurrentRunID, ReopenSlotIDs: reopened,
	})
	return result.Run, err
}

// A cancellation owns the dispatch gate through its RPC. After a disconnect
// only the cancelled slots record the pending delivery.
func (h *Hub) checkRetryCancellationLocked(ctx context.Context, id string) error {
	if op := h.inflightDispatch[id]; op != nil && op.cancel != nil {
		return fmt.Errorf("%w: cancellation reserved for run %s", domain.ErrConflict, id)
	}
	count, err := h.store.CountActiveSlotsByRun(ctx, id)
	if err != nil || count > 0 {
		return err
	}
	slots, err := h.store.ListSlotsByRunID(ctx, id)
	if err != nil {
		return err
	}
	for _, slot := range slots {
		if slot.Status == domain.PlanSlotStatusCancelled {
			return fmt.Errorf("%w: cancellation pending for run %s", domain.ErrConflict, id)
		}
	}
	return nil
}

// freshRetryLocked requires h.reconcileMu.Lock.
func (h *Hub) freshRetryLocked(ctx context.Context, old domain.Run, slot domain.PlanSlot, reopened []string) (domain.Run, error) {
	var meta runMetadata
	if old.CreatedByPlanID == "" && slot.ID == "" {
		var known bool
		var err error
		meta, known, err = h.loadRunMetadataCached(old.ID, false)
		if err != nil {
			return domain.Run{}, err
		}
		if !known {
			return domain.Run{}, fmt.Errorf("%w: execution metadata for standalone run %s is unavailable", domain.ErrConflict, old.ID)
		}
		for _, art := range meta.Spec.Artifacts {
			if err := domain.ValidateArtifactName(art.Name); err != nil {
				return domain.Run{}, err
			}
		}
	}
	deps, err := h.store.ListRunDeps(ctx, old.ID)
	if err != nil {
		return domain.Run{}, err
	}
	var shas []string
	for _, dep := range deps {
		if dep.ArtifactName != "" {
			shas = append(shas, dep.ArtifactSHA256)
		}
	}
	copies, err := h.store.ListArtifactLocationsBySHAs(ctx, shas)
	if err != nil {
		return domain.Run{}, err
	}
	for _, dep := range deps {
		if dep.ArtifactName == "" {
			continue
		}
		if _, cached := h.blobs.Path(dep.ArtifactSHA256); cached {
			continue
		}
		available, err := h.usableCopies(ctx, copies[dep.ArtifactSHA256])
		if err != nil {
			return domain.Run{}, fmt.Errorf("retry input %q: %w", dep.ArtifactName, err)
		}
		if !available {
			return domain.Run{}, fmt.Errorf("%w: %q", errRetryInputMissing, dep.ArtifactName)
		}
	}
	var retryWarnings []string
	for _, w := range old.Warnings {
		if !strings.HasPrefix(w, "shared_gpu:") {
			retryWarnings = append(retryWarnings, w)
		}
	}
	run := domain.Run{
		ID: domain.NewULID(), ExperimentID: old.ExperimentID, CreatedByPlanID: old.CreatedByPlanID,
		VariantID: old.VariantID, VariantRevision: old.VariantRevision, BaseVariantID: old.BaseVariantID,
		Scope: old.Scope, Priority: old.Priority, StepName: old.StepName, Kind: old.Kind,
		SnapshotCommit: old.SnapshotCommit, CodeTreeHash: old.CodeTreeHash, Fingerprint: old.Fingerprint,
		IdempotencyKey: old.IdempotencyKey, Command: old.Command, MatrixVars: old.MatrixVars,
		DeclaredEnvHash: old.DeclaredEnvHash, DatasetManifests: old.DatasetManifests,
		BaseWeightsSHA256: old.BaseWeightsSHA256, Warnings: retryWarnings,
		GPUMemoryMiB: old.GPUMemoryMiB,
	}
	if slot.ID != "" {
		run.CreatedByPlanID = slot.PlanID
	}
	event := h.transitionEvent("run_retried")
	params := store.CommitRetryParams{OldRunID: old.ID, SlotID: slot.ID, SlotExpectedRunID: slot.CurrentRunID,
		ReopenSlotIDs: reopened, Deps: deps, NewRun: run, Event: &event}
	var result store.CommitRetryResult
	if run.CreatedByPlanID == "" {
		meta.GPUMemoryMiB = old.GPUMemoryMiB
		result, err = h.commitStandaloneRetry(ctx, params, meta, h.store.CommitRetry)
	} else {
		result, err = h.store.CommitRetry(ctx, params)
	}
	if err == nil {
		h.notifyEvents(result.Run)
	}
	return result.Run, err
}

// Prepare external inputs before publishing the retry. Only a confirmed
// rollback permits deleting them, in reverse preparation order.
func (h *Hub) commitStandaloneRetry(ctx context.Context, params store.CommitRetryParams, meta runMetadata,
	commit func(context.Context, store.CommitRetryParams) (store.CommitRetryResult, error)) (store.CommitRetryResult, error) {
	run := params.NewRun
	if err := h.saveRunMetadata(run.ID, meta); err != nil {
		return store.CommitRetryResult{}, err
	}
	cleanup := context.WithoutCancel(ctx)
	var smokeRef string
	if run.Scope == domain.RunScopeScratch {
		smokeRef = domain.SmokeGitRef(run.ID)
		if _, err := h.git.SnapshotRef(ctx, "", run.SnapshotCommit, smokeRef); err != nil {
			return store.CommitRetryResult{}, errors.Join(err, h.removeRunMetadata(run.ID))
		}
	}
	result, err := commit(ctx, params)
	if err == nil {
		return result, nil
	}
	if _, lookupErr := h.store.GetRunByID(cleanup, run.ID); !errors.Is(lookupErr, domain.ErrNotFound) {
		return result, errors.Join(err, lookupErr)
	}
	if smokeRef != "" {
		err = errors.Join(err, h.git.DeleteRef(cleanup, smokeRef))
	}
	return result, errors.Join(err, h.removeRunMetadata(run.ID))
}

func (h *Hub) transitionEvent(kind string) domain.Event {
	return domain.Event{TS: h.cfg.Clock().UTC(), Type: kind, Payload: []byte(`{"node_id":""}`)}
}

func (h *Hub) transitionPlanLocked(ctx context.Context, id string, status domain.PlanStatus, kind string) (domain.Plan, error) {
	plan, _, err := h.store.UpdatePlanStatusWithEvent(ctx, id, status, h.transitionEvent(kind))
	if err == nil {
		h.notifyPlan(plan)
	}
	return plan, err
}

func (h *Hub) notifyPlan(plan domain.Plan) {
	h.notifyEvents(domain.Run{ExperimentID: plan.ExperimentID, CreatedByPlanID: plan.ID})
}

func (h *Hub) planEvent(ctx context.Context, eventType string, plan domain.Plan) error {
	return h.event(ctx, eventType, "", domain.Run{ExperimentID: plan.ExperimentID, CreatedByPlanID: plan.ID})
}

func planTerminal(status domain.PlanStatus) bool {
	return status == domain.PlanStatusCompleted || status == domain.PlanStatusFailed || status == domain.PlanStatusCancelled
}

func (h *Hub) WaitEvent(ctx context.Context, req transport.WaitEventRequest) (transport.WaitEventResponse, error) {
	if req.Limit < 0 || (req.Payload != "" && req.Payload != "full" && req.Payload != "summary") {
		return transport.WaitEventResponse{}, fmt.Errorf("%w: invalid event payload or limit", domain.ErrInvalidArgument)
	}
	if req.ExperimentID != "" {
		exp, err := h.store.GetExperimentByID(ctx, req.ExperimentID)
		if errors.Is(err, domain.ErrNotFound) {
			exp, err = h.store.GetExperimentByName(ctx, req.ExperimentID)
		}
		if err != nil {
			return transport.WaitEventResponse{}, err
		}
		req.ExperimentID = exp.ID
	}
	seconds := int64(req.TimeoutSeconds)
	if seconds <= 0 {
		seconds = 30
	}
	timer := time.NewTimer(time.Duration(min(seconds, math.MaxInt64/int64(time.Second))) * time.Second)
	defer timer.Stop()
	filter := store.EventFilter{Limit: lookaheadLimit(req.Limit), AfterSeq: req.AfterSeq, PlanID: req.PlanID, RunID: req.RunID, ExperimentID: req.ExperimentID}
	response := transport.WaitEventResponse{LastSeq: req.AfterSeq, Events: []domain.Event{}}
	notify, unsubscribe := h.subscribeEvents(req)
	defer unsubscribe()
	for {

		terminal, err := h.waitTargetTerminal(ctx, req)
		if err != nil {
			return response, err
		}
		events, err := h.store.ListEventsFiltered(ctx, filter)
		if err != nil {
			return response, err
		}
		if len(events) > 0 {
			if req.Limit > 0 && len(events) > req.Limit {
				response.HasMore = true
				events = events[:req.Limit]
			}
			if req.Payload == "summary" {
				for i := range events {
					if events[i].Type == domain.EventTypeConclusionRecorded {
						events[i].Payload, err = conclusionEventSummary(events[i].Payload)
						if err != nil {
							return response, err
						}
					}
				}
			}
			response.Events, response.LastSeq = events, events[len(events)-1].Seq
		}
		response.Terminal = terminal
		if terminal || len(events) > 0 {
			return response, nil
		}
		select {
		case <-notify:
		case <-h.daemonCtx.Done():
			return response, h.daemonCtx.Err()
		case <-timer.C:
			return response, nil
		case <-ctx.Done():
			return response, ctx.Err()
		}
	}
}

// Decode just the three fields needed by a waiter, leaving frozen evidence on disk.
func conclusionEventSummary(payload json.RawMessage) (json.RawMessage, error) {
	var rec struct {
		ID         string `json:"id"`
		Decision   string `json:"decision"`
		EvidenceID string `json:"evidence_id"`
	}
	if err := json.Unmarshal(payload, &rec); err != nil {
		return nil, err
	}
	return json.Marshal(map[string]string{"judgment_id": rec.ID, "decision": rec.Decision, "evidence_id": rec.EvidenceID})
}

func (h *Hub) waitTargetTerminal(ctx context.Context, req transport.WaitEventRequest) (bool, error) {
	var terminal bool
	if req.PlanID != "" {
		plan, err := h.store.GetPlanByID(ctx, req.PlanID)
		if err != nil {
			return false, err
		}
		terminal = planTerminal(plan.Status)
	}
	if req.RunID != "" {
		run, err := h.store.GetRunByID(ctx, req.RunID)
		if err != nil {
			return false, err
		}
		terminal = terminal || run.Status.IsTerminal()
	}
	return terminal, nil
}

func (h *Hub) subscribeEvents(req transport.WaitEventRequest) (<-chan struct{}, func()) {
	return h.events.subscribe(req)
}

func (h *Hub) notifyEvents(run domain.Run) {
	h.events.notify(run)
}
