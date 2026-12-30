package hub

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"

	"github.com/ennes323/perilea/internal/compare"
	"github.com/ennes323/perilea/internal/domain"
	"github.com/ennes323/perilea/internal/scheduler"
	"github.com/ennes323/perilea/internal/store"
	"github.com/ennes323/perilea/internal/transport"
)

func decodeSavedPlanSpec(plan domain.Plan) (domain.SavedPlanSpec, error) {
	return domain.DecodeSavedPlanSpec(plan.Spec)
}

func armByName(spec domain.PlanSpec, name string) (domain.PlanArmSpec, bool) {
	for _, arm := range spec.Arms {
		if arm.Name == name {
			return arm, true
		}
	}
	return domain.PlanArmSpec{}, false
}

func slotArm(spec domain.PlanSpec, slot domain.PlanSlot) (domain.PlanArmSpec, error) {
	name, _ := domain.ParsePlanArmVariantKey(slot.VariantKey)
	arm, ok := armByName(spec, name)
	if !ok {
		return arm, fmt.Errorf("%w: arm for slot %s in saved plan", domain.ErrNotFound, slot.ID)
	}
	return arm, nil
}

func decodeMatrixKeyNumbers(matrixKey string) (map[string]any, error) {
	if matrixKey == "" {
		return nil, nil
	}
	var vars map[string]any
	err := domain.UnmarshalJSONNumbers([]byte(matrixKey), &vars)
	return vars, err
}

func (h *Hub) SubmitPlan(ctx context.Context, req transport.SubmitPlanRequest) (response transport.SubmitPlanResponse, resultErr error) {
	if req.ClientRequestID != "" {
		plan, err := h.store.GetPlanByClientRequestID(ctx, req.ClientRequestID)
		if err == nil {
			response, err := h.planSubmission(ctx, plan, true, req.Scratch)
			response.DryRun = req.DryRun
			return response, err
		}
		if !errors.Is(err, domain.ErrNotFound) {
			return response, err
		}
	}
	if err := req.Spec.ResolvePriorities(); err != nil {
		return response, err
	}
	if r := req.Spec.Research; r != nil {
		if req.Spec.HasArms() && r.Baseline != "" {
			if _, ok := armByName(req.Spec, r.Baseline); !ok {
				return response, fmt.Errorf("%w: research baseline %q is not a declared arm", domain.ErrInvalidArgument, r.Baseline)
			}
		}
	}
	for _, step := range req.Spec.Steps {
		if err := validateEnvMap(step.Env); err != nil {
			return response, err
		}
	}
	h.lifecycleMu.RLock()
	ledgerWritten := sync.OnceFunc(h.lifecycleMu.RUnlock)
	defer ledgerWritten()
	exp, err := h.writableExperiment(ctx, req.Spec.Experiment)
	if err != nil {
		return response, err
	}
	if r := req.Spec.Research; r != nil && r.FollowsJudgmentID != "" {
		_, found, err := h.store.FindConclusionByID(ctx, exp.ID, r.FollowsJudgmentID)
		if err != nil {
			return response, err
		}
		if !found {
			return response, fmt.Errorf("%w: follows_judgment_id %q not found in experiment %q", domain.ErrNotFound, r.FollowsJudgmentID, exp.DisplayName())
		}
	}
	// The stored spec names targets by their initial names, so a rename does not change the plan.
	spec := req.Spec
	spec.Experiment, spec.Variants, spec.Arms = exp.Name, slices.Clone(spec.Variants), slices.Clone(spec.Arms)
	saved := domain.SavedPlanSpec{
		Scratch: req.Scratch,
		Config:  exp.Config, Variants: make(map[string]domain.Variant), StepCode: make(map[string]domain.PlanCode),
	}
	plan := domain.Plan{
		ID: domain.NewULID(), ExperimentID: exp.ID, Name: req.Spec.Name,
		ClientRequestID: req.ClientRequestID, Status: domain.PlanStatusActive,
	}
	variantIDs := make(map[string]string, len(spec.Variants))
	declare := func(name string) (string, error) {
		v, err := h.writableVariant(ctx, exp, name)
		if err != nil {
			return "", err
		}
		v.CurrentName = ""
		saved.Variants[v.ID], variantIDs[v.Name] = v, v.ID
		return v.Name, nil
	}
	for i, name := range spec.Variants {
		if spec.Variants[i], err = declare(name); err != nil {
			return response, err
		}
	}
	for i, arm := range spec.Arms {
		spec.Arms[i].Code, err = declare(arm.Code)
		if errors.Is(err, domain.ErrNotFound) {
			return response, fmt.Errorf("%w: arm %q code variant %q", domain.ErrNotFound, arm.Name, arm.Code)
		}
		if err != nil {
			return response, err
		}
		// Old names count, because a lookup by an old name still finds the variant.
		named, lookupErr := h.store.GetVariantByName(ctx, exp.ID, arm.Name)
		if lookupErr == nil && named.ID != variantIDs[spec.Arms[i].Code] {
			return response, fmt.Errorf("%w: arm %q shadows an existing variant", domain.ErrInvalidArgument, arm.Name)
		}
		if lookupErr != nil && !errors.Is(lookupErr, domain.ErrNotFound) {
			return response, lookupErr
		}
	}
	if r := spec.Research; r != nil {
		research := *r
		if !spec.HasArms() && research.Baseline != "" {
			v, err := h.writableVariant(ctx, exp, research.Baseline)
			if err == nil {
				research.Baseline = v.Name
			} else if !errors.Is(err, domain.ErrNotFound) {
				return response, err
			}
		}
		if r.ChangedVarsByArm != nil {
			research.ChangedVarsByArm = make(map[string]map[string]any, len(r.ChangedVarsByArm))
			for name, vars := range r.ChangedVarsByArm {
				// In a plan with arms, each key is an arm. Otherwise the name resolves first, so an
				// old variant name gets the old-name refusal.
				if _, isArm := armByName(spec, name); !isArm {
					v, err := h.writableVariant(ctx, exp, name)
					if spec.HasArms() || errors.Is(err, domain.ErrNotFound) || (err == nil && !slices.Contains(spec.Variants, v.Name)) {
						return response, fmt.Errorf("%w: research changed_vars_by_arm names undeclared candidate %q", domain.ErrInvalidArgument, name)
					}
					if err != nil {
						return response, err
					}
					name = v.Name
				}
				research.ChangedVarsByArm[name] = vars
			}
		}
		spec.Research = &research
	}
	// Only the ledger winner may publish permanent plan refs. Gitstore
	// deliberately refuses to delete permanent refs, even for duplicate requests.
	var pendingRefs, planRefs []string
	defer func() {
		if len(pendingRefs) > 0 {
			resultErr = errors.Join(resultErr, h.git.DeleteRefs(context.WithoutCancel(ctx), pendingRefs))
		}
	}()
	for i, step := range spec.Steps {
		if step.EffectiveScope() != domain.PlanSlotScopePlan {
			continue
		}
		target := "refs/perilea/staging/" + domain.NewULID()
		// A variant name, also an old one, never falls back to a Git ref of that name.
		var code domain.PlanCode
		v, err := h.writableVariant(ctx, exp, step.Code)
		switch {
		case err == nil:
			if req.Scratch {
				v.CurrentName = ""
				saved.Variants[v.ID] = v
			}
			spec.Steps[i].Code, code = v.Name, domain.PlanCode{Key: v.ID, Commit: v.SnapshotCommit, Tree: v.CodeTreeHash}
		case errors.Is(err, domain.ErrNotFound):
			code, err = h.resolvePlanRef(ctx, exp, step.Code, target, req.DryRun)
		}
		if err != nil {
			return response, fmt.Errorf("step %s code: %w", step.Name, err)
		}
		if !req.DryRun && code.Key == "code" {
			pendingRefs = append(pendingRefs, target)
			planRefs = append(planRefs, fmt.Sprintf("refs/perilea/plans/%s/%d", plan.ID, i))
		}
		saved.StepCode[step.Name] = code
	}
	saved.PlanSpec = spec
	for _, step := range spec.Steps {
		for _, alias := range slices.Sorted(maps.Keys(step.Uses)) {
			ref, _ := domain.ParseUseRef(step.Uses[alias])
			if ref.Kind != domain.UseRefRun {
				continue
			}
			input, err := h.resolveExternalInput(ctx, exp.ID, step, alias, ref, true, saved.Scratch)
			if err != nil {
				return response, fmt.Errorf("step %s input %s: %w", step.Name, alias, err)
			}
			saved.HubExternalInputs = append(saved.HubExternalInputs, input)
		}
	}
	expanded, err := scheduler.Expand(plan.ID, spec, variantIDs)
	if err != nil {
		return response, err
	}
	// Validate the placements that will actually run. Every arm may have
	// replaced a base step's allowlist, including with an explicit empty list.
	for _, entry := range expanded.Slots {
		if _, err := planStepPlacement(saved, entry.Step); err != nil {
			return response, err
		}
	}
	var releaseWeights func()
	saved.Inputs, releaseWeights, err = h.resolveRunInputs(ctx, exp.Config, req.DryRun)
	if err != nil {
		return response, err
	}
	defer releaseWeights()
	plan.Spec, err = json.Marshal(saved)
	if err != nil {
		return response, err
	}

	slots := make([]domain.PlanSlot, 0, len(expanded.Slots))
	for _, entry := range expanded.Slots {
		if req.Scratch {
			entry.Slot.VariantID = ""
		}
		slots = append(slots, entry.Slot)
	}
	if req.DryRun {
		return h.previewPlan(ctx, plan, saved, expanded, slots)
	}

	dependent := make(map[string]bool)
	for _, dep := range expanded.Deps {
		dependent[dep.SlotID] = true
	}
	h.reconcileMu.Lock()
	// Teardown can fence a worker after preflight while its ledger locations
	// are still present. Hold the fence lock until the protection rows commit.
	if len(saved.HubExternalInputs) > 0 {
		for _, step := range saved.Steps {
			if _, err := h.verifyExternalInputs(ctx, exp.ID, saved, step); err != nil {
				h.reconcileMu.Unlock()
				var pending *checkpointRead
				if errors.As(err, &pending) {
					return response, fmt.Errorf("%w: checkpoint changed during submission: %s", domain.ErrPrecondition, pending.path)
				}
				return response, err
			}
		}
	}
	h.workspaceGate.RLock()
	plan, _, existed, err := h.store.CreatePlanWithSlots(ctx, plan, slots, expanded.Deps)
	if err != nil || existed {
		// Release both locks. For an existing plan, planSubmission takes a fresh
		// read lock to reload the plan, slots, dependencies and runs.
		h.workspaceGate.RUnlock()
		h.reconcileMu.Unlock()
		if err != nil {
			return response, err
		}
		return h.planSubmission(ctx, plan, true, req.Scratch)
	}
	h.dirtyPlans = true
	var operationErr error
	for _, entry := range expanded.Slots {
		if !dependent[entry.Slot.ID] {
			_, err := h.bindPlanSlotLocked(ctx, plan, saved, entry.Slot, entry.Step, nil, nil)
			operationErr = errors.Join(operationErr, err)
		}
	}
	operationErr = errors.Join(operationErr, h.planEvent(context.WithoutCancel(ctx), "plan_submitted", plan))
	// End admission before publishing Git refs and releasing lifecycleMu.
	// Scheduling takes a fresh write lock if it proceeds, and
	// planSubmission takes a fresh read lock for the response.
	h.workspaceGate.RUnlock()
	h.reconcileMu.Unlock()
	pinnedRefs := make([]string, 0, len(pendingRefs))
	for i, ref := range pendingRefs {
		if _, err := h.git.SnapshotRef(context.WithoutCancel(ctx), "", ref, planRefs[i]); err != nil {
			operationErr = errors.Join(operationErr, fmt.Errorf("pin plan ref %s: %w", planRefs[i], err))
			continue
		}
		pinnedRefs = append(pinnedRefs, ref)
	}
	pendingRefs = pinnedRefs
	ledgerWritten()
	if operationErr == nil {
		operationErr = h.ScheduleOnce(ctx)
	}
	if h.daemonCtx.Err() != nil {
		return transport.SubmitPlanResponse{Plan: plan}, errors.Join(operationErr, h.daemonCtx.Err())
	}
	response, err = h.planSubmission(context.WithoutCancel(ctx), plan, false, req.Scratch)
	if err == nil {
		operationErr = submissionErrors(operationErr, plan.ID, response.Runs, &response.Warnings)
	}
	return response, errors.Join(operationErr, err)
}

func (h *Hub) previewPlan(ctx context.Context, plan domain.Plan, spec domain.SavedPlanSpec, expanded scheduler.ExpandResult, slots []domain.PlanSlot) (transport.SubmitPlanResponse, error) {
	response := transport.SubmitPlanResponse{DryRun: true, Plan: plan, Slots: slots, Warnings: planSpecWarnings(spec.PlanSpec)}
	var err error
	if !spec.Scratch {
		response.DesignVerification, err = h.research().verifyPlanPreSubmit(ctx, plan.ExperimentID, spec.PlanSpec)
		if err != nil {
			return response, err
		}
		response.Warnings = append(response.Warnings, compare.FormatDesignWarnings(response.DesignVerification)...)
	}
	created := make(map[string]runOutputs)
	depsBySlot := slotDependencies(expanded.Deps)
	state := scheduler.DAGState{PlanStatus: plan.Status, Spec: spec.PlanSpec, Slots: slices.Clone(slots), Deps: expanded.Deps}
	byID := make(map[string]domain.PlanSlot, len(slots))
	index := make(map[string]int, len(slots))
	for i, slot := range slots {
		byID[slot.ID], index[slot.ID] = slot, i
	}
	for {
		decision := scheduler.EvaluateDAG(state)
		for _, id := range decision.BlockedSlots {
			i := index[id]
			state.Slots[i].Status = domain.PlanSlotStatusBlocked
			response.Slots[i] = state.Slots[i]
			byID[id] = state.Slots[i]
		}
		if len(decision.ReadySlots) == 0 {
			break
		}
		for _, id := range decision.ReadySlots {
			i := index[id]
			slot, entry := state.Slots[i], expanded.Slots[i]
			bindings, runDeps, err := h.slotInputs(ctx, plan, spec, slot, entry.Step, byID, depsBySlot[id])
			switch {
			case errors.Is(err, domain.ErrNotFound):
				slot.Status = domain.PlanSlotStatusBlocked
				response.Slots[i] = slot
			case err != nil:
				return response, err
			default:
				run, err := newPlanRun(plan, spec, slot, entry.Step, bindings)
				if err != nil {
					return response, err
				}
				h.reconcileMu.RLock()
				candidate, reused, err := h.reusablePlanRun(ctx, spec, entry.Step, run.IdempotencyKey)
				blocked := errors.Is(err, domain.ErrConflict)
				if err == nil && !reused && slot.Scope == domain.PlanSlotScopePlan {
					err = h.previewCollectedInputs(ctx, state.Slots, runDeps)
					if errors.Is(err, domain.ErrNotFound) {
						blocked = true
						response.Warnings = append(response.Warnings, err.Error())
					}
				}
				h.reconcileMu.RUnlock()
				if blocked {
					slot.Status = domain.PlanSlotStatusBlocked
					response.Slots[i] = slot
					state.Slots[i], byID[id] = slot, slot
					continue
				}
				if err != nil {
					return response, err
				}
				slot.Status = domain.PlanSlotStatusActive
				if reused {
					slot.Reused, slot.CurrentRunID = true, candidate.ID
					if candidate.Status == domain.RunStatusSucceeded {
						slot.Status = domain.PlanSlotStatusSucceeded
					}
					response.Slots[i] = slot
					response.ReusedCount++
				} else if have, ok := created[run.IdempotencyKey]; ok {
					// Another arm will create this run. There is no ledger ID yet.
					if have.satisfies(entry.Step.Artifacts, entry.Step.ResultFiles) {
						response.Slots[i].Reused = true
						response.ReusedCount++
					} else {
						slot.Status = domain.PlanSlotStatusBlocked
						response.Slots[i] = slot
					}
				} else {
					if !spec.Scratch && spec.Scheduling.ShouldReuseCompleted() {
						created[run.IdempotencyKey] = declaredOutputs(entry.Step.Artifacts, planResultFiles(spec.Config, entry.Step))
					}
					response.CreatedCount++
				}
			}
			state.Slots[i], byID[id] = slot, slot
		}
	}
	for _, slot := range state.Slots {
		if slot.Status == domain.PlanSlotStatusPending {
			response.PendingDownstreamCount++
		}
	}
	response.CurrentNames, err = h.planCurrentNames(ctx, plan.ExperimentID, spec, response.DesignVerification)
	return response, err
}

// Dry runs have no stored plan for upstreamManifest. Check the same
// collected paths in slot order, including only participating upstream runs.
func (h *Hub) previewCollectedInputs(ctx context.Context, slots []domain.PlanSlot, deps []domain.RunDep) error {
	upstream := make(map[string]bool, len(deps))
	for _, dep := range deps {
		upstream[dep.DependsOnRunID] = true
	}
	artifacts, err := h.readUpstreamArtifacts(ctx, slices.Collect(maps.Keys(upstream)))
	if err != nil {
		return err
	}
	for _, slot := range slots {
		id := slot.CurrentRunID
		if !upstream[id] || slot.Status != domain.PlanSlotStatusSucceeded {
			continue
		}
		entry := domain.UpstreamManifestEntry{
			RunID: id, HubRunDir: filepath.Join(h.cfg.HubHome, "runs", id), ResultPaths: make(map[string]string),
		}
		if err := h.collectManifestPaths(&entry, artifacts); err != nil {
			return err
		}
		delete(upstream, id)
	}
	return nil
}

func (h *Hub) resolvePlanRef(ctx context.Context, exp domain.Experiment, ref, target string, dryRun bool) (domain.PlanCode, error) {
	if dryRun {
		for _, dir := range []string{h.git.BarePath(), exp.RepoPath} {
			commit, err := readGitObject(ctx, dir, ref+"^{commit}")
			if err != nil {
				var exit *exec.ExitError
				if errors.As(err, &exit) && exit.ExitCode() == 1 {
					continue
				}
				return domain.PlanCode{}, err
			}
			tree, err := readGitObject(ctx, dir, commit+"^{tree}")
			return domain.PlanCode{Key: "code", Commit: commit, Tree: tree}, err
		}
		return domain.PlanCode{}, fmt.Errorf("%w: Git ref %q", domain.ErrNotFound, ref)
	}

	snapshot, err := h.git.SnapshotRef(ctx, "", ref, target)
	if errors.Is(err, domain.ErrNotFound) {
		snapshot, err = h.git.SnapshotRef(ctx, exp.RepoPath, ref, target)
	}
	return domain.PlanCode{Key: "code", Commit: snapshot.SnapshotCommit, Tree: snapshot.CodeTreeHash}, err
}

func readGitObject(ctx context.Context, dir, object string) (string, error) {
	cmd := readGitCommand(ctx, dir, "rev-parse", "--verify", "--quiet", "--end-of-options", object)
	out, err := cmd.Output()
	return strings.TrimSpace(string(out)), err
}

func readGitCommand(ctx context.Context, dir string, args ...string) *exec.Cmd {
	cmd := exec.CommandContext(ctx, "git", append([]string{"-C", dir}, args...)...)
	for _, entry := range os.Environ() {
		if !strings.HasPrefix(entry, "GIT_") {
			cmd.Env = append(cmd.Env, entry)
		}
	}
	cmd.Env = append(cmd.Env, "GIT_OPTIONAL_LOCKS=0", "GIT_NO_LAZY_FETCH=1", "GIT_TERMINAL_PROMPT=0")
	return cmd
}

// Only inspection responses materialize the default. Stored plan bytes and
// canonical PlanSpec JSON (including unknown fields and exact numbers) stay intact.
func inspectPlan(plan *domain.Plan, runs []domain.Run, verification *domain.PlanDesignVerification) error {
	if len(runs) == 0 {
		displayCancelledDesign(*plan, verification)
	}
	var spec map[string]json.RawMessage
	if err := json.Unmarshal(plan.Spec, &spec); err != nil {
		return err
	}
	if spec == nil {
		return nil
	}
	var scheduling map[string]json.RawMessage
	if raw := spec["scheduling"]; raw != nil {
		if err := json.Unmarshal(raw, &scheduling); err != nil {
			return err
		}
	}
	if scheduling["max_retries"] != nil {
		return nil
	}
	if scheduling == nil {
		scheduling = make(map[string]json.RawMessage)
	}
	scheduling["max_retries"] = json.RawMessage("0")
	raw, err := json.Marshal(scheduling)
	if err != nil {
		return err
	}
	spec["scheduling"] = raw
	plan.Spec, err = json.Marshal(spec)
	return err
}

// Call only for a display snapshot with no bound runs. The comparison and
// conclusion paths must never include mutable plan status in frozen evidence.
func displayCancelledDesign(plan domain.Plan, verification *domain.PlanDesignVerification) string {
	if plan.Status != domain.PlanStatusCancelled || verification == nil || verification.Status != domain.DesignVerificationPending {
		return ""
	}
	const reason = "Plan cancelled before any run was bound."
	verification.Status = domain.DesignVerificationUnverified
	verification.Phase = "observed"
	verification.Findings = append(verification.Findings, domain.DesignFinding{Kind: domain.DesignFindingNoSucceededRuns, Phase: verification.Phase, Message: reason})
	return reason
}

func (h *Hub) GetPlan(ctx context.Context, planID string) (transport.PlanDetailResponse, error) {
	h.reconcileMu.RLock()
	result, err := h.getPlanRLocked(ctx, planID)
	h.reconcileMu.RUnlock()
	if err != nil {
		return result, err
	}
	saved, err := decodeSavedPlanSpec(result.Plan)
	if err != nil {
		return result, err
	}
	if saved.Research != nil && !saved.Scratch {
		result.DesignVerification, err = h.research().verifySavedPlanSnapshot(ctx, result.Plan, saved, result.Slots, result.Runs)
		if err != nil {
			return result, err
		}
	}
	if err := inspectPlan(&result.Plan, result.Runs, result.DesignVerification); err != nil {
		return result, err
	}
	result.CurrentNames, err = h.planCurrentNames(ctx, result.Plan.ExperimentID, saved, result.DesignVerification)
	return result, err
}

func (s *researchService) verifyPlanSnapshot(ctx context.Context, plan domain.Plan, slots []domain.PlanSlot, runs []domain.Run) (*domain.PlanDesignVerification, error) {
	saved, err := decodeSavedPlanSpec(plan)
	if err != nil || saved.Research == nil || saved.Scratch {
		return nil, err
	}
	return s.verifySavedPlanSnapshot(ctx, plan, saved, slots, runs)
}

// A retry can replace slot bindings after the read lock is released. Project
// each arm from the captured slots and runs before reading config files.
func (s *researchService) verifySavedPlanSnapshot(ctx context.Context, plan domain.Plan, saved domain.SavedPlanSpec, slots []domain.PlanSlot, runs []domain.Run) (*domain.PlanDesignVerification, error) {
	if !saved.HasArms() {
		return s.verifyPlanObservedWithSpec(ctx, plan, saved, runs, true, nil)
	}
	byID := make(map[string]domain.Run, len(runs))
	for _, run := range runs {
		byID[run.ID] = run
	}
	var observations []compare.Observation
	for _, slot := range slots {
		if slot.Scope != domain.PlanSlotScopeMatrix || slot.CurrentRunID == "" {
			continue
		}
		o, err := slotObservation(plan, saved.PlanSpec, slot, byID, saved.Variants, planCohortID(plan.ID))
		if err != nil {
			return nil, err
		}
		observations = append(observations, o)
	}
	if err := newRunConfigs(s).applyAll(observations); err != nil {
		return nil, err
	}
	findings, err := s.baselineDriftFindings(ctx, plan.ExperimentID, plan.ID, saved, nil)
	if err != nil {
		return nil, err
	}
	return verifyArmObservations(saved.PlanSpec, observations, findings)
}

func (h *Hub) planCurrentNames(ctx context.Context, experimentID string, spec domain.SavedPlanSpec, design *domain.PlanDesignVerification) (*domain.CurrentNames, error) {
	exp, err := h.store.GetExperimentByID(ctx, experimentID)
	if err != nil {
		return nil, err
	}
	t := newTargets(spec.Experiment)
	for _, v := range spec.Variants {
		t.variants[v.Name] = true
	}
	for _, name := range spec.PlanSpec.Variants {
		t.variants[name] = true
	}
	for _, arm := range spec.Arms {
		t.variants[arm.Code] = true
	}
	for _, step := range spec.Steps {
		if code, ok := spec.StepCode[step.Name]; ok && code.Key != "code" {
			t.variants[step.Code] = true
		}
	}
	if spec.Research != nil && !spec.HasArms() {
		t.variants[spec.Research.Baseline] = true
		for name := range spec.Research.ChangedVarsByArm {
			t.variants[name] = true
		}
	}
	t.design(design, spec.HasArms())
	return reportCurrentNames(ctx, h.store, exp, t)
}

// getPlanRLocked requires h.reconcileMu.RLock (or Lock).
func (h *Hub) getPlanRLocked(ctx context.Context, planID string) (transport.PlanDetailResponse, error) {
	var result transport.PlanDetailResponse
	var err error
	result.Plan, err = h.store.GetPlanByID(ctx, planID)
	if err != nil {
		return result, err
	}
	result.Slots, err = h.store.ListPlanSlots(ctx, planID)
	if err != nil {
		return result, err
	}
	result.Deps, err = h.store.ListPlanSlotDeps(ctx, planID)
	if err != nil {
		return result, err
	}
	seen := make(map[string]bool)
	var ids []string
	for _, slot := range result.Slots {
		if id := slot.CurrentRunID; id != "" && !seen[id] {
			seen[id] = true
			ids = append(ids, id)
		}
	}
	runs, err := getRunsMap(ctx, h.store, ids, nil)
	if err != nil {
		return result, err
	}
	for _, id := range ids {
		run, ok := runs[id]
		if !ok {
			return result, fmt.Errorf("%w: run %s", domain.ErrNotFound, id)
		}
		result.Runs = append(result.Runs, run)
	}
	return result, nil
}

func (h *Hub) planSubmission(ctx context.Context, plan domain.Plan, existed, scratch bool) (transport.SubmitPlanResponse, error) {
	h.reconcileMu.RLock()
	detail, err := h.getPlanRLocked(ctx, plan.ID)
	h.reconcileMu.RUnlock()
	result := transport.SubmitPlanResponse{Plan: detail.Plan, Slots: detail.Slots, Runs: detail.Runs, Existed: existed}
	for _, slot := range detail.Slots {
		switch {
		case slot.Reused:
			result.ReusedCount++
		case slot.CurrentRunID != "":
			result.CreatedCount++
		case slot.Status == domain.PlanSlotStatusPending:
			result.PendingDownstreamCount++
		}
	}
	if err != nil {
		return result, err
	}
	saved, err := decodeSavedPlanSpec(detail.Plan)
	if err != nil {
		return result, err
	}
	if saved.Scratch != scratch {
		return transport.SubmitPlanResponse{}, fmt.Errorf("%w: client_request_id belongs to a different scratch mode", domain.ErrConflict)
	}
	result.Warnings = planSpecWarnings(saved.PlanSpec)
	result.Warnings = append(result.Warnings, h.capacityWarnings(ctx, result.Runs)...)
	if saved.Research != nil && !saved.Scratch {
		dv, err := h.research().verifySavedPlanSnapshot(ctx, detail.Plan, saved, detail.Slots, detail.Runs)
		if err != nil {
			return result, err
		}
		result.DesignVerification = dv
		drifts, err := h.research().specBaselineDrifts(ctx, detail.Plan.ExperimentID, detail.Plan.ID, saved.PlanSpec, saved.Variants, nil)
		if err != nil {
			return result, err
		}
		preSubmit, err := verifyPreSubmitBudget(saved.PlanSpec, drifts)
		if err != nil {
			return result, err
		}
		result.Warnings = append(result.Warnings, compare.FormatDesignWarnings(preSubmit)...)
	}
	result.CurrentNames, err = h.planCurrentNames(ctx, detail.Plan.ExperimentID, saved, result.DesignVerification)
	return result, err
}

func planResultFiles(config domain.ExperimentConfig, step domain.PlanStepSpec) []string {
	if len(step.ResultFiles) > 0 {
		return step.ResultFiles
	}
	return config.ResultFiles
}

func planStepNodes(planNodes []string, step domain.PlanStepSpec) ([]string, error) {
	if len(step.Nodes) == 0 || slices.Contains(step.Nodes, "auto") {
		return planNodes, nil
	}
	if len(planNodes) == 0 || slices.Contains(planNodes, "auto") {
		return step.Nodes, nil
	}
	var nodes []string
	for _, node := range step.Nodes {
		if slices.Contains(planNodes, node) {
			nodes = append(nodes, node)
		}
	}
	if len(nodes) == 0 {
		return nil, fmt.Errorf("%w: step %q nodes do not overlap scheduling.nodes", domain.ErrInvalidArgument, step.Name)
	}
	return nodes, nil
}

// A plan-scoped run always needs a Hub-local node, so the plan's node pool does not apply to it.
func planStepPlacement(spec domain.SavedPlanSpec, step domain.PlanStepSpec) ([]string, error) {
	if step.EffectiveScope() == domain.PlanSlotScopePlan {
		return nil, nil
	}
	return planStepNodes(spec.Scheduling.Nodes, step)
}

func newPlanRun(plan domain.Plan, spec domain.SavedPlanSpec, slot domain.PlanSlot, step domain.PlanStepSpec, bindings []domain.UpstreamBinding) (domain.Run, error) {
	run := domain.Run{
		ID: domain.NewULID(), CreatedByPlanID: plan.ID, ExperimentID: plan.ExperimentID,
		Scope: domain.RunScopeMatrix, Status: domain.RunStatusQueued, Priority: step.RunPriority(),
		StepName: step.Name, Kind: step.EffectiveKind(), Command: step.Command,
		GPUMemoryMiB: step.GPUMemoryMiB,
	}
	// Scratch slots retain their matrix identity in VariantKey. Resolve
	// the code from the submission snapshot even after renames or revisions.
	if spec.Scratch && slot.Scope == domain.PlanSlotScopeMatrix {
		slot.VariantID = slot.VariantKey
		if spec.HasArms() {
			arm, err := slotArm(spec.PlanSpec, slot)
			if err != nil {
				return run, err
			}
			for id, v := range spec.Variants {
				if v.Name == arm.Code {
					slot.VariantID = id
					break
				}
			}
		}
		if spec.Variants[slot.VariantID].ID == "" {
			return run, fmt.Errorf("%w: scratch slot %s has no saved code", domain.ErrNotFound, slot.ID)
		}
	}
	key := slot.VariantID
	if slot.Scope == domain.PlanSlotScopePlan {
		code := spec.StepCode[step.Name]
		run.Scope = domain.RunScopePlan
		run.SnapshotCommit, run.CodeTreeHash, key = code.Commit, code.Tree, "plan:"+code.Key
		if spec.HasArms() {
			key = domain.PlanArmReportVariantKey(code.Key, plan.ID, slot.ID)
		}
	} else {
		vars, err := decodeMatrixKeyNumbers(slot.MatrixKey)
		if err != nil {
			return run, err
		}
		if spec.HasArms() {
			arm, err := slotArm(spec.PlanSpec, slot)
			if err != nil {
				return run, err
			}
			if _, overridden := arm.Steps[step.Name]; overridden {
				// Keep pre-override keys stable. Placement-specific runs have a
				// separate reuse key, while fingerprints still describe research inputs.
				digest, err := domain.CanonicalDigest(map[string]any{"variant": key, "gpus": step.GPUs, "gpu_memory_mib": step.GPUMemoryMiB, "nodes": step.Nodes, "pool": spec.Scheduling.Nodes})
				if err != nil {
					return run, err
				}
				key = "arm-resources:v1:" + digest
			}
			run.Command = domain.AssembleArmCommand(step.Command, arm.ExtraArgs[step.Name])
			maps.Copy(vars, arm.Vars)
		}
		run.MatrixVars = vars
		v := spec.Variants[slot.VariantID]
		run.VariantID, run.VariantRevision = v.ID, &v.Revision
		run.SnapshotCommit, run.CodeTreeHash = v.SnapshotCommit, v.CodeTreeHash
	}
	if spec.Scratch {
		run.Scope = domain.RunScopeScratch
		run.BaseVariantID = run.VariantID
		if code := spec.StepCode[step.Name]; slot.Scope == domain.PlanSlotScopePlan && code.Key != "code" {
			run.BaseVariantID = code.Key
		}
		if run.BaseVariantID == "" {
			// A plan-scoped step can name a Git ref directly.
			run.SourceCommit = run.SnapshotCommit
		} else {
			run.SourceCommit = spec.Variants[run.BaseVariantID].SourceCommit
		}
		run.VariantID, run.VariantRevision = "", nil
	}
	// A resume is a fresh run, even for the same checkpoint and command.
	if slices.ContainsFunc(spec.HubExternalInputs, func(in domain.SavedPlanExternalInput) bool { return in.Step == step.Name }) {
		key = "resume:" + slot.ID
	}
	err := prepareRunIdentity(&run, key, spec.Config, spec.Inputs, step.VenvPath, mergeEnv(spec.Config.Env, step.Env), bindings)
	return run, err
}

// advancePlansLocked requires h.reconcileMu.Lock.
func (h *Hub) advancePlansLocked(ctx context.Context) error {
	return h.advancePlansForPassLocked(ctx, make(planSpecs))
}

type checkpointFailuresKey struct{}

// advancePlansForPassLocked requires h.reconcileMu.Lock.
func (h *Hub) advancePlansForPassLocked(ctx context.Context, specs planSpecs) error {
	// A digest miss invalidates all mutable plan/slot observations. Restart
	// from active plans after dropping both locks for the file read.
	// Record per-pass read errors by path so a failing copy lets sibling copies
	// run and an unreadable plan becomes a per-plan schedulingFailure without
	// stalling later active plans or looping on a continuously mutating file.
	failed := make(map[string]error)
	passCtx := context.WithValue(ctx, checkpointFailuresKey{}, failed)
	for {
		err := h.advanceCheckedPlansLocked(passCtx, specs)
		var pending *checkpointRead
		if !errors.As(err, &pending) {
			return err
		}
		h.reconcileMu.Unlock()
		readErr := h.readCheckpoint(ctx, pending)
		h.reconcileMu.Lock()
		if readErr != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			failed[pending.path] = readErr
		}
	}
}

func (h *Hub) advanceCheckedPlansLocked(ctx context.Context, specs planSpecs) error {
	// A cancellation waiter can resume after Close has drained its operation.
	if h.daemonCtx.Err() != nil {
		return nil
	}
	// All entry points, including scheduler and collector wakeups, converge
	// here. No worker I/O runs during plan advancement.
	h.workspaceGate.RLock()
	defer h.workspaceGate.RUnlock()
	h.dirtyPlans = true
	plans, err := h.store.ListActivePlans(ctx)
	if err != nil {
		return err
	}
	var advanceErr error
	for _, plan := range plans {
		if err := h.advancePlanLocked(ctx, plan, specs); err != nil {
			var pending *checkpointRead
			if errors.As(err, &pending) {
				return pending
			}
			advanceErr = errors.Join(advanceErr, &schedulingFailure{planID: plan.ID, cause: fmt.Errorf("advance plan %s: %w", plan.ID, err)})
		}
	}
	h.dirtyPlans = advanceErr != nil
	return advanceErr
}

// advancePlanLocked requires h.reconcileMu.Lock.
func (h *Hub) advancePlanLocked(ctx context.Context, plan domain.Plan, specs planSpecs) error {
	spec, err := specs.get(plan)
	if err != nil {
		return err
	}
	deps, err := h.store.ListPlanSlotDeps(ctx, plan.ID)
	if err != nil {
		return err
	}
	depsBySlot := slotDependencies(deps)
	for {
		slots, err := h.store.ListPlanSlots(ctx, plan.ID)
		if err != nil {
			return err
		}
		byID := make(map[string]domain.PlanSlot, len(slots))
		var activeIDs []string
		for _, slot := range slots {
			if slot.Status == domain.PlanSlotStatusActive {
				activeIDs = append(activeIDs, slot.CurrentRunID)
			}
		}
		active, err := getRunsMap(ctx, h.store, activeIDs, nil)
		if err != nil {
			return err
		}
		updates := make(map[string]domain.PlanSlotStatus)
		progressed := false
		for i, slot := range slots {
			if slot.Status == domain.PlanSlotStatusActive {
				run, ok := active[slot.CurrentRunID]
				if !ok {
					return fmt.Errorf("%w: run %s", domain.ErrNotFound, slot.CurrentRunID)
				}
				switch run.Status {
				case domain.RunStatusSucceeded:
					slot.Status = domain.PlanSlotStatusSucceeded
				case domain.RunStatusFailed:
					retry, err := h.retrySlotLocked(ctx, run, slot, spec, nil, true)
					switch {
					case errors.Is(err, errRetryDeferred), errors.Is(err, errCleaningInput):
						// Completion dirties plans again. Other slots can progress now.
					case errors.Is(err, store.ErrExternalInput), errors.Is(err, errRetryInputMissing), errors.Is(err, errInvalidSavedOutput):
						if _, err := h.blockPlanSlotLocked(ctx, slot, err); err != nil {
							return err
						}
						progressed = true
					case errors.Is(err, errRetryBudget):
						slot.Status = domain.PlanSlotStatusFailed
					case err != nil:
						return err
					default:
						// Another arm in this pass may still refer to the same
						// failed run. Let it follow the link we just committed.
						if retry.RetryOfRunID == run.ID {
							run.SupersededBy = retry.ID
							active[run.ID] = run
						}
						progressed = true
					}
				case domain.RunStatusBlocked:
					if _, err := h.blockPlanSlotLocked(ctx, slot, fmt.Errorf("run %s blocked: %s", run.ID, run.FailureReason)); err != nil {
						return err
					}
					progressed = true
				case domain.RunStatusLost:
					slot.Status = domain.PlanSlotStatusFailed
				case domain.RunStatusCancelled:
					slot.Status = domain.PlanSlotStatusCancelled
				}
				if slot.Status != slots[i].Status {
					updates[slot.ID] = slot.Status
					slots[i] = slot
				}
			}
			byID[slot.ID] = slot
		}
		decision := scheduler.EvaluateDAG(scheduler.DAGState{PlanStatus: plan.Status, Spec: spec.PlanSpec, Slots: slots, Deps: deps})
		for _, id := range decision.BlockedSlots {
			updates[id] = domain.PlanSlotStatusBlocked
		}
		if len(updates) > 0 {
			if err := h.store.UpdatePlanSlotStatuses(ctx, updates); err != nil {
				return err
			}
		}

		for _, id := range decision.ReadySlots {
			slot := byID[id]
			step, err := domain.EffectiveStep(spec, slot)
			if err != nil {
				return err
			}
			bound, err := h.bindPlanSlotLocked(ctx, plan, spec, slot, step, byID, depsBySlot[id])
			if err != nil {
				return err
			}
			progressed = progressed || bound
		}
		if progressed {
			continue
		}
		if decision.AllTerminal && decision.NextPlanStatus != plan.Status {
			_, err := h.transitionPlanLocked(ctx, plan.ID, decision.NextPlanStatus, "plan_"+string(decision.NextPlanStatus))
			return err
		}
		return nil
	}
}

// A shared run takes its placement from its creating plan. Other slots
// may be aliases, or may have attached after it was queued.
func (h *Hub) effectiveRunStep(ctx context.Context, saved domain.SavedPlanSpec, run domain.Run) (domain.PlanStepSpec, error) {
	slot := domain.PlanSlot{StepName: run.StepName}
	if saved.HasArms() && (run.Scope == domain.RunScopeMatrix || saved.Scratch) {
		slots, err := h.store.ListSlotsByRunID(ctx, run.ID)
		if err != nil {
			return domain.PlanStepSpec{}, err
		}
		for _, candidate := range slots {
			if candidate.PlanID == run.CreatedByPlanID && candidate.StepName == run.StepName {
				slot = candidate
				break
			}
		}
	}
	return domain.EffectiveStep(saved, slot)
}

func slotDependencies(deps []domain.PlanSlotDep) map[string][]domain.PlanSlotDep {
	bySlot := make(map[string][]domain.PlanSlotDep)
	for _, dep := range deps {
		bySlot[dep.SlotID] = append(bySlot[dep.SlotID], dep)
	}
	return bySlot
}

var errCleaningInput = fmt.Errorf("%w: only copy is undergoing ephemeral cleanup", domain.ErrConflict)

// A cleanup fence precedes remote deletion. The ledger still says present
// until cleanup succeeds. Keep provenance even for an unavailable copy.
func (h *Hub) usableCopies(ctx context.Context, copies []domain.ArtifactLocation) (bool, error) {
	cleaning := false
	for _, loc := range copies {
		if loc.State != domain.ArtifactLocationStatePresent {
			continue
		}
		if loc.LocationKind == domain.ArtifactLocationKindHub || !h.registry.cleanupInProgress() {
			return true, nil
		}
		busy, err := h.isNodeCleaning(ctx, loc.NodeID)
		if err != nil {
			return false, err
		}
		if !busy {
			return true, nil
		}
		cleaning = true
	}
	if cleaning {
		return false, errCleaningInput
	}
	return false, nil
}

func (h *Hub) planSlotInputs(ctx context.Context, slot domain.PlanSlot, step domain.PlanStepSpec, slots map[string]domain.PlanSlot, deps []domain.PlanSlotDep) ([]domain.UpstreamBinding, []domain.RunDep, error) {
	if step.EffectiveScope() == domain.PlanSlotScopePlan || slot.Scope == domain.PlanSlotScopePlan {
		producers := make(map[string]string)
		for _, dep := range deps {
			if dep.ArtifactName == "" {
				continue
			}
			if previous, ok := producers[dep.Alias]; ok && previous != dep.DependsOnSlotID {
				return nil, nil, domain.PlanUseFanInError(step.Name, dep.Alias, slots[dep.DependsOnSlotID].StepName)
			}
			producers[dep.Alias] = dep.DependsOnSlotID
		}
	}
	var bindings []domain.UpstreamBinding
	var runDeps []domain.RunDep
	var ids []string
	for _, dep := range deps {
		if dep.ArtifactName != "" {
			ids = append(ids, slots[dep.DependsOnSlotID].CurrentRunID)
		}
	}
	artifacts, err := h.readUpstreamArtifacts(ctx, ids)
	if err != nil {
		return nil, nil, err
	}
	seen := make(map[domain.RunDep]bool, len(deps))
	for _, dep := range deps {
		up := slots[dep.DependsOnSlotID]
		if up.Status != domain.PlanSlotStatusSucceeded && step.EffectiveOnUpstreamFailure() == domain.OnUpstreamFailureRunPartial && dep.ArtifactName == "" {
			continue
		}
		runDep := domain.RunDep{DependsOnRunID: up.CurrentRunID, ArtifactName: dep.ArtifactName, Alias: dep.Alias}
		if dep.ArtifactName != "" {
			if up.Status != domain.PlanSlotStatusSucceeded {
				return nil, nil, fmt.Errorf("%w: upstream slot %s did not succeed, artifact %q is unavailable", domain.ErrNotFound, up.ID, dep.ArtifactName)
			}
			artifact, err := artifacts.lookup(up.CurrentRunID, dep.ArtifactName)
			if err != nil {
				return nil, nil, err
			}
			if _, cached := h.blobs.Path(artifact.SHA256); !cached {
				locations := artifacts.locations[artifact.ID]
				available, err := h.usableCopies(ctx, locations)
				if err != nil {
					return nil, nil, fmt.Errorf("upstream run %s artifact %q: %w", up.CurrentRunID, dep.ArtifactName, err)
				}
				if !available {
					return nil, nil, fmt.Errorf("%w: upstream run %s artifact %q has no present copies", domain.ErrNotFound, up.CurrentRunID, dep.ArtifactName)
				}
			}
			runDep.ArtifactSHA256 = artifact.SHA256
		}
		if seen[runDep] {
			continue
		}
		seen[runDep] = true
		runDeps = append(runDeps, runDep)
		bindings = append(bindings, domain.UpstreamBinding{
			RunID: runDep.DependsOnRunID, ArtifactName: runDep.ArtifactName, ArtifactSHA256: runDep.ArtifactSHA256, Alias: runDep.Alias,
		})
	}
	return bindings, runDeps, nil
}

func (h *Hub) reusablePlanRun(ctx context.Context, spec domain.SavedPlanSpec, step domain.PlanStepSpec, key string) (domain.Run, bool, error) {
	if spec.Scratch || !spec.Scheduling.ShouldReuseCompleted() {
		return domain.Run{}, false, nil
	}
	candidates, err := h.store.ListReusableRunsByIdempotencyKey(ctx, key)
	if err != nil || len(candidates) == 0 {
		return domain.Run{}, false, err
	}
	for _, candidate := range candidates {
		// Redelivery rechecks ownership after a failed call. Only a live
		// reservation can still cancel a run without that recheck.
		if op := h.inflightDispatch[candidate.ID]; !candidate.Status.IsTerminal() && op != nil && op.cancel != nil {
			continue
		}
		ok, err := h.canReusePlanRun(ctx, spec, step, candidate)
		if ok || err != nil {
			return candidate, ok, err
		}
	}
	return domain.Run{}, false, nil
}

func (h *Hub) canReusePlanRun(ctx context.Context, spec domain.SavedPlanSpec, step domain.PlanStepSpec, candidate domain.Run) (bool, error) {
	if spec.Scratch != (candidate.Scope == domain.RunScopeScratch) {
		return false, nil
	}
	if candidate.Status != domain.RunStatusSucceeded {
		if err := h.checkActivePlacement(ctx, spec, step, candidate); err != nil {
			return false, err
		}
	} else if len(candidate.GPUIDs) != step.GPUs {
		return false, nil
	}
	return h.compatibleOutputs(ctx, candidate, step.Artifacts, step.ResultFiles)
}

// A result can be collected under an artifact alias. An artifact request
// additionally requires that exact alias to identify the requested path.
type runOutputs struct {
	artifacts map[domain.PlanArtifactSpec]bool
	paths     map[string]bool
}

func declaredOutputs(arts []domain.PlanArtifactSpec, results []string) runOutputs {
	out := runOutputs{make(map[domain.PlanArtifactSpec]bool), make(map[string]bool)}
	for _, art := range arts {
		out.artifacts[art] = true
		out.paths[art.Path] = true
	}
	for _, path := range results {
		out.paths[path] = true
	}
	return out
}

func (o runOutputs) satisfies(arts []domain.PlanArtifactSpec, results []string) bool {
	for _, art := range arts {
		if !o.artifacts[art] {
			return false
		}
	}
	for _, path := range results {
		if !o.paths[path] {
			return false
		}
	}
	return true
}

func planArtifacts(arts []transport.ArtifactSpec) []domain.PlanArtifactSpec {
	specs := make([]domain.PlanArtifactSpec, 0, len(arts))
	for _, art := range arts {
		specs = append(specs, domain.PlanArtifactSpec{Name: art.Name, Path: art.Path})
	}
	return specs
}

func (h *Hub) compatibleOutputs(ctx context.Context, candidate domain.Run, arts []domain.PlanArtifactSpec, results []string) (bool, error) {
	if len(arts)+len(results) == 0 {
		return true, nil
	}
	if candidate.Status != domain.RunStatusSucceeded {
		meta, err := h.readRunMetadata(ctx, candidate, domain.Plan{}, nil, false)
		if err != nil {
			return false, err
		}
		if !declaredOutputs(planArtifacts(meta.Spec.Artifacts), meta.Spec.ResultFiles).satisfies(arts, results) {
			return false, fmt.Errorf("%w: active run %s has incompatible outputs", domain.ErrConflict, candidate.ID)
		}
		return true, nil
	}
	artifacts, err := h.store.ListArtifactsByRun(ctx, candidate.ID)
	if err != nil {
		return false, err
	}
	locations, err := h.store.ListArtifactLocationsByRun(ctx, candidate.ID)
	if err != nil {
		return false, err
	}
	var produced []domain.PlanArtifactSpec
	prefix := "/runs/" + candidate.ID + "/out/"
	for _, art := range artifacts {
		copies := locations[art.ID]
		available, err := h.usableCopies(ctx, copies)
		if err != nil && !errors.Is(err, errCleaningInput) {
			return false, err
		}
		if !available {
			continue
		}
		// Relay may leave only a Hub copy. Retain the deleted producer's provenance.
		for _, loc := range copies {
			if loc.LocationKind == domain.ArtifactLocationKindWorker && loc.NodeID == candidate.NodeID {
				if _, rel, ok := strings.Cut(filepath.ToSlash(loc.AbsPath), prefix); ok {
					produced = append(produced, domain.PlanArtifactSpec{Name: art.Name, Path: rel})
				}
			}
		}
	}
	return declaredOutputs(produced, nil).satisfies(arts, results), nil
}

// Legacy idempotency keys ignore placement, so a slot may attach to an unfinished run
// only when that run can start wherever the slot allows and takes the same GPUs.
// Otherwise the slot would wait on, or run under, constraints it never declared.
func (h *Hub) checkActivePlacement(ctx context.Context, spec domain.SavedPlanSpec, step domain.PlanStepSpec, run domain.Run) error {
	want, err := planStepPlacement(spec, step)
	if err != nil {
		return err
	}
	haveGPUs, haveGPUMem, have := len(run.GPUIDs), run.GPUMemoryMiB, []string{run.NodeID}
	if run.Status == domain.RunStatusQueued {
		meta, err := h.readRunMetadata(ctx, run, domain.Plan{}, nil, false)
		if err != nil {
			return err
		}
		haveGPUs, haveGPUMem, have = meta.GPUsRequired, meta.GPUMemoryMiB, meta.AllowedNodes
	}
	nodes, err := h.store.ListNodes(ctx, false)
	if err != nil {
		return err
	}
	canonical := func(name string) string {
		if i := slices.IndexFunc(nodes, func(n domain.Node) bool { return n.ID == name || n.Name == name }); i >= 0 {
			return nodes[i].ID
		}
		return name
	}
	anyNode := func(names []string) bool { return len(names) == 0 || slices.Contains(names, "auto") }
	within := anyNode(want) || (!anyNode(have) && !slices.ContainsFunc(have, func(name string) bool {
		return !slices.ContainsFunc(want, func(w string) bool { return canonical(w) == canonical(name) })
	}))
	if haveGPUMem != step.GPUMemoryMiB {
		return fmt.Errorf("%w: run %s has gpu_memory_mib=%d, but step %q needs %d", domain.ErrConflict, run.ID, haveGPUMem, step.Name, step.GPUMemoryMiB)
	}
	if haveGPUs == step.GPUs && within && (spec.Scratch || (run.Scope == domain.RunScopePlan) == (step.EffectiveScope() == domain.PlanSlotScopePlan)) {
		return nil
	}
	return fmt.Errorf("%w: run %s is %s with %d GPUs on nodes %v, but step %q needs %d GPUs on nodes %v; cancel that run or wait for it to finish, then resubmit",
		domain.ErrConflict, run.ID, run.Status, haveGPUs, have, step.Name, step.GPUs, want)
}

// blockPlanSlotLocked requires h.reconcileMu.Lock.
func (h *Hub) blockPlanSlotLocked(ctx context.Context, slot domain.PlanSlot, reason error) (bool, error) {
	payload, err := json.Marshal(map[string]string{"slot_id": slot.ID, "step": slot.StepName, "reason": reason.Error()})
	if err != nil {
		return false, err
	}
	event, err := h.store.UpdatePlanSlotStatusesWithEvent(ctx, map[string]domain.PlanSlotStatus{slot.ID: domain.PlanSlotStatusBlocked},
		domain.Event{Type: "plan_slot_blocked", TS: h.cfg.Clock().UTC(), Payload: payload})
	if err != nil {
		return false, err
	}
	h.notifyEvents(domain.Run{ExperimentID: event.ExperimentID, CreatedByPlanID: event.PlanID})
	return true, nil
}

// Existing runs keep their ledger keys. Pending slots and fresh retries
// create new runs, including from plans saved before name validation.
var errInvalidSavedOutput = errors.New("invalid saved output")

func validateSavedOutputs(step domain.PlanStepSpec) error {
	for _, art := range step.Artifacts {
		if err := domain.ValidateArtifactName(art.Name); err != nil {
			return fmt.Errorf("%w: %w", errInvalidSavedOutput, err)
		}
	}
	return nil
}

// bindPlanSlotLocked requires h.reconcileMu.Lock.
func (h *Hub) bindPlanSlotLocked(ctx context.Context, plan domain.Plan, spec domain.SavedPlanSpec, slot domain.PlanSlot, step domain.PlanStepSpec, slots map[string]domain.PlanSlot, deps []domain.PlanSlotDep) (bool, error) {
	if err := validateSavedOutputs(step); err != nil {
		return h.blockPlanSlotLocked(ctx, slot, err)
	}
	bindings, runDeps, err := h.slotInputs(ctx, plan, spec, slot, step, slots, deps)
	if errors.Is(err, errCleaningInput) {
		return false, nil // Re-evaluate after cleanup, including failed teardown.
	}
	if errors.Is(err, store.ErrExternalInput) || errors.Is(err, domain.ErrNotFound) || errors.Is(err, domain.ErrInvalidArgument) {
		return h.blockPlanSlotLocked(ctx, slot, err)
	}
	if err != nil {
		return false, err
	}

	run, err := newPlanRun(plan, spec, slot, step, bindings)
	if err != nil {
		return false, err
	}
	candidate, reuse, err := h.reusablePlanRun(ctx, spec, step, run.IdempotencyKey)
	if errors.Is(err, domain.ErrConflict) {
		return h.blockPlanSlotLocked(ctx, slot, err)
	}
	if err != nil {
		return false, err
	}
	var manifest domain.UpstreamManifest
	if slot.Scope == domain.PlanSlotScopePlan && !reuse {
		// Check the collected inputs before a run exists. A run bound to an
		// unreadable manifest would stay queued and fail again on every pass.
		if manifest, err = h.upstreamManifest(ctx, run, runDeps, planSpecs{plan.ID: spec}); errors.Is(err, domain.ErrNotFound) {
			return h.blockPlanSlotLocked(ctx, slot, err)
		} else if err != nil {
			return false, err
		}
	}
	bound, reused, err := h.store.BindSlotRun(ctx, store.BindSlotRunParams{SlotID: slot.ID, Run: run, ReuseCompleted: reuse, ReuseRunID: candidate.ID, Deps: runDeps})
	if errors.Is(err, store.ErrExternalInput) {
		return h.blockPlanSlotLocked(ctx, slot, err)
	}
	if errors.Is(err, domain.ErrConflict) && !reuse {
		// A matching nonterminal run can occupy the ledger's unique active key.
		// Leave this slot pending so it can create its own run once the key is free.
		active, lookupErr := h.store.ListReusableRunsByIdempotencyKey(ctx, run.IdempotencyKey)
		if lookupErr == nil {
			for _, existing := range active {
				if !existing.Status.IsTerminal() {
					return false, nil
				}
			}
		}
	}
	if err != nil {
		return false, err
	}
	if !reused && len(step.Nodes) > 0 {
		if _, err := h.runMetadataForPass(ctx, bound, plan, planSpecs{plan.ID: spec}); err != nil {
			return true, err
		}
	}
	if slot.Scope == domain.PlanSlotScopePlan && !reused {
		_, err = h.saveUpstreamManifest(bound.ID, manifest)
	}
	return true, err
}

func (h *Hub) resolveExternalInput(ctx context.Context, experiment string, step domain.PlanStepSpec, alias string, ref domain.UseRef, allowRead, scratch bool) (domain.SavedPlanExternalInput, error) {
	var in domain.SavedPlanExternalInput
	run, err := h.store.GetRunByID(ctx, ref.RunID)
	if err != nil {
		return in, err
	}
	if !scratch && run.Scope == domain.RunScopeScratch && run.CreatedByPlanID != "" {
		return in, fmt.Errorf("%w: formal plans cannot resume from scratch DAG run %s", domain.ErrPrecondition, run.ID)
	}
	if run.ExperimentID != experiment {
		return in, fmt.Errorf("%w: producer %s belongs to a different experiment", domain.ErrInvalidArgument, run.ID)
	}
	if run.Status != domain.RunStatusSucceeded && !(step.AllowUnsuccessfulInputs && (run.Status == domain.RunStatusFailed || run.Status == domain.RunStatusCancelled)) {
		return in, fmt.Errorf("%w: producer %s is %s (allow_unsuccessful_inputs permits only failed or cancelled)", domain.ErrPrecondition, run.ID, run.Status)
	}
	art, err := h.store.GetArtifactByRunAndName(ctx, run.ID, ref.Artifact)
	if err != nil {
		return in, err
	}
	if digest, err := hex.DecodeString(art.SHA256); err != nil || len(digest) != 32 {
		return in, fmt.Errorf("%w: invalid SHA-256 on %s/%s", domain.ErrPrecondition, run.ID, art.Name)
	}
	locations, err := h.store.ListArtifactLocations(ctx, art.ID)
	if err != nil {
		return in, err
	}
	if err := h.verifyCheckpointCopies(ctx, art, locations, allowRead); err != nil {
		return in, err
	}
	// A retired worker location still identifies the original basename.
	for _, loc := range locations {
		if loc.LocationKind == domain.ArtifactLocationKindWorker {
			in.FileName = filepath.Base(loc.AbsPath)
			break
		}
		if loc.State == domain.ArtifactLocationStatePresent {
			in.FileName = filepath.Base(loc.AbsPath)
		}
	}
	in.Step, in.Alias, in.ArtifactID, in.ArtifactName, in.RunID, in.SHA256 = step.Name, alias, art.ID, art.Name, run.ID, art.SHA256
	return in, nil
}

func (h *Hub) verifyExternalInputs(ctx context.Context, experiment string, spec domain.SavedPlanSpec, step domain.PlanStepSpec) ([]domain.RunDep, error) {
	var deps []domain.RunDep
	for alias, value := range step.Uses {
		ref, ok := domain.ParseUseRef(value)
		if !ok {
			return nil, fmt.Errorf("%w: invalid saved uses %q", store.ErrExternalInput, value)
		}
		if ref.Kind != domain.UseRefRun {
			continue
		}
		current, err := h.resolveExternalInput(ctx, experiment, step, alias, ref, false, spec.Scratch)
		if err != nil {
			if errors.Is(err, domain.ErrPrecondition) || errors.Is(err, domain.ErrInvalidArgument) || errors.Is(err, domain.ErrNotFound) {
				return nil, fmt.Errorf("%w: %w", store.ErrExternalInput, err)
			}
			return nil, err
		}
		if !slices.Contains(spec.HubExternalInputs, current) {
			return nil, fmt.Errorf("%w: %w: %s/%s does not match saved artifact and SHA-256", store.ErrExternalInput, domain.ErrPrecondition, ref.RunID, ref.Artifact)
		}
		deps = append(deps, current.RunDep())
	}
	return deps, nil
}

func (h *Hub) slotInputs(ctx context.Context, plan domain.Plan, spec domain.SavedPlanSpec, slot domain.PlanSlot, step domain.PlanStepSpec, slots map[string]domain.PlanSlot, deps []domain.PlanSlotDep) ([]domain.UpstreamBinding, []domain.RunDep, error) {
	bindings, runDeps, err := h.planSlotInputs(ctx, slot, step, slots, deps)
	if err != nil {
		return nil, nil, err
	}
	inputs, err := h.verifyExternalInputs(ctx, plan.ExperimentID, spec, step)
	if err != nil {
		return nil, nil, err
	}
	for _, in := range inputs {
		bindings = append(bindings, domain.UpstreamBinding{RunID: in.DependsOnRunID, Alias: in.Alias, ArtifactName: in.ArtifactName, ArtifactSHA256: in.ArtifactSHA256})
	}
	return bindings, append(runDeps, inputs...), nil
}

// A locked caller requests a read and then repeats its admission decision.
// File identity includes ctime so restoring size and mtime cannot reuse a hash.
type checkpointRead struct {
	path    string
	version blobVersion
}

func (r *checkpointRead) Error() string { return "checkpoint needs verification: " + r.path }

type checkpointHash struct {
	version blobVersion
	digest  string
}

func (h *Hub) readCheckpoint(ctx context.Context, r *checkpointRead) error {
	// Hash under the Hub's lifetime context so one cancelled caller cannot fail
	// concurrent readers sharing the same file version, while still letting each
	// waiter exit promptly if its own context ends.
	ch := h.checkpointReads.DoChan(fmt.Sprintf("%q:%v", r.path, r.version), func() (any, error) {
		if saved, ok := h.checkpointHashes.Load(r.path); ok && saved.(checkpointHash).version == r.version {
			return nil, nil
		}
		digest, size, err := hashRegularFile(h.daemonCtx, r.path)
		if err != nil {
			return nil, err
		}
		current, err := localBlobVersion(r.path)
		if err != nil {
			return nil, err
		}
		if size != r.version.size || current != r.version {
			return nil, fmt.Errorf("%w: checkpoint changed while hashing %q", domain.ErrPrecondition, r.path)
		}
		h.checkpointHashes.Store(r.path, checkpointHash{r.version, digest})
		return nil, nil
	})
	select {
	case res := <-ch:
		return res.Err
	case <-ctx.Done():
		return ctx.Err()
	}
}

// checkpointFile pairs a digest with the same stat used to accept it.
// Locked callers use allowRead=false and must restart on a checkpointRead.
func (h *Hub) checkpointFile(ctx context.Context, path string, allowRead bool) (checkpointHash, error) {
	if failed, ok := ctx.Value(checkpointFailuresKey{}).(map[string]error); ok {
		if readErr, seen := failed[path]; seen {
			return checkpointHash{}, readErr
		}
	}
	version, err := localBlobVersion(path)
	if err != nil {
		return checkpointHash{}, err
	}
	if saved, ok := h.checkpointHashes.Load(path); ok {
		hash := saved.(checkpointHash)
		if hash.version == version {
			return hash, nil
		}
	}
	pending := &checkpointRead{path, version}
	if !allowRead {
		return checkpointHash{}, pending
	}
	if err := h.readCheckpoint(ctx, pending); err != nil {
		return checkpointHash{}, err
	}
	return h.checkpointFile(ctx, path, false)
}

func (h *Hub) verifyCheckpointCopies(ctx context.Context, art domain.Artifact, locations []domain.ArtifactLocation, allowRead bool) error {
	var unavailable error
	// A valid Hub copy survives worker cleanup. A stale sibling cannot veto it.
	for _, kind := range []domain.ArtifactLocationKind{domain.ArtifactLocationKindHub, domain.ArtifactLocationKindWorker} {
		for _, loc := range locations {
			if loc.LocationKind != kind || loc.State != domain.ArtifactLocationStatePresent {
				continue
			}
			available, err := h.usableCopies(ctx, []domain.ArtifactLocation{loc})
			if err != nil {
				unavailable = errors.Join(unavailable, err)
				continue
			}
			if !available {
				continue
			}
			root := h.cfg.HubHome
			if kind == domain.ArtifactLocationKindWorker {
				node, err := h.artifactNode(ctx, loc.NodeID)
				if err != nil {
					if !errors.Is(err, domain.ErrNotFound) {
						unavailable = errors.Join(unavailable, err)
					}
					continue
				}
				// The remote worker registered the verified digest. Transfers check it again.
				if node.Mode.IsRemote() {
					return nil
				}
				root = node.WorkRoot
			}
			if _, err := artifactRelativePath(root, loc.AbsPath); err != nil {
				continue
			}
			hash, err := h.checkpointFile(ctx, loc.AbsPath, allowRead)
			if err != nil {
				if !errors.Is(err, os.ErrNotExist) && !errors.Is(err, domain.ErrInvalidArgument) {
					unavailable = errors.Join(unavailable, err)
				}
				continue
			}
			if hash.digest == art.SHA256 && hash.version.size == art.SizeBytes {
				return nil
			}
		}
	}
	if unavailable != nil {
		return unavailable
	}
	return fmt.Errorf("%w: %s/%s missing or SHA-256 mismatch", domain.ErrPrecondition, art.RunID, art.Name)
}
