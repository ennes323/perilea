package hub

import (
	"context"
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
			response, err := h.planSubmission(ctx, plan, true)
			response.DryRun = req.DryRun
			return response, err
		}
		if !errors.Is(err, domain.ErrNotFound) {
			return response, err
		}
	}
	if err := req.Spec.Validate(); err != nil {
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
		if _, err := planStepNodes(req.Spec.Scheduling.Nodes, step); err != nil {
			return response, err
		}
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
	spec.Experiment, spec.Variants, spec.Arms, spec.Steps = exp.Name, slices.Clone(spec.Variants), slices.Clone(spec.Arms), slices.Clone(spec.Steps)
	saved := domain.SavedPlanSpec{
		Config: exp.Config, Variants: make(map[string]domain.Variant), StepCode: make(map[string]domain.PlanCode),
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
	expanded, err := scheduler.Expand(plan.ID, spec, variantIDs)
	if err != nil {
		return response, err
	}
	saved.Inputs, err = h.resolveRunInputs(ctx, exp.Config, req.DryRun)
	if err != nil {
		return response, err
	}
	plan.Spec, err = json.Marshal(saved)
	if err != nil {
		return response, err
	}

	slots := make([]domain.PlanSlot, 0, len(expanded.Slots))
	for _, entry := range expanded.Slots {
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
		return h.planSubmission(ctx, plan, true)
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
		if _, err := h.git.SnapshotRef(context.WithoutCancel(ctx), "", ref, planRefs[i], ""); err != nil {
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
	response, err = h.planSubmission(context.WithoutCancel(ctx), plan, false)
	return response, errors.Join(operationErr, err)
}

func (h *Hub) previewPlan(ctx context.Context, plan domain.Plan, spec domain.SavedPlanSpec, expanded scheduler.ExpandResult, slots []domain.PlanSlot) (transport.SubmitPlanResponse, error) {
	response := transport.SubmitPlanResponse{DryRun: true, Plan: plan, Slots: slots, Warnings: planSpecWarnings(spec.PlanSpec)}
	var err error
	response.DesignVerification, err = h.research().verifyPlanPreSubmit(ctx, plan.ExperimentID, spec.PlanSpec)
	if err != nil {
		return response, err
	}
	response.Warnings = append(response.Warnings, compare.FormatDesignWarnings(response.DesignVerification)...)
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
			bindings, runDeps, err := h.planSlotInputs(ctx, slot, entry.Step, byID, depsBySlot[id])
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
				if err == nil && !reused && run.Scope == domain.RunScopePlan {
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
					if spec.Scheduling.ShouldReuseCompleted() {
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
	response.CurrentNames, err = h.experimentCurrentNames(ctx, plan.ExperimentID, response)
	return response, err
}

// Dry runs have no stored plan for buildUpstreamManifest. Check the same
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

	snapshot, err := h.git.SnapshotRef(ctx, "", ref, target, "")
	if errors.Is(err, domain.ErrNotFound) {
		snapshot, err = h.git.SnapshotRef(ctx, exp.RepoPath, ref, target, "")
	}
	return domain.PlanCode{Key: "code", Commit: snapshot.SnapshotCommit, Tree: snapshot.CodeTreeHash}, err
}

func readGitObject(ctx context.Context, dir, object string) (string, error) {
	cmd := exec.CommandContext(ctx, "git", "-C", dir, "rev-parse", "--verify", "--quiet", "--end-of-options", object)
	for _, entry := range os.Environ() {
		if !strings.HasPrefix(entry, "GIT_") {
			cmd.Env = append(cmd.Env, entry)
		}
	}
	cmd.Env = append(cmd.Env, "GIT_OPTIONAL_LOCKS=0", "GIT_NO_LAZY_FETCH=1", "GIT_TERMINAL_PROMPT=0")
	out, err := cmd.Output()
	return strings.TrimSpace(string(out)), err
}

func (h *Hub) GetPlan(ctx context.Context, planID string) (transport.PlanDetailResponse, error) {
	h.reconcileMu.RLock()
	result, err := h.getPlanRLocked(ctx, planID)
	h.reconcileMu.RUnlock()
	if err != nil {
		return result, err
	}
	if result.DesignVerification, err = h.research().verifyPlanSnapshot(ctx, result.Plan, result.Slots, result.Runs); err != nil {
		return result, err
	}
	result.CurrentNames, err = h.experimentCurrentNames(ctx, result.Plan.ExperimentID, result)
	return result, err
}

func (s *researchService) verifyPlanSnapshot(ctx context.Context, plan domain.Plan, slots []domain.PlanSlot, runs []domain.Run) (*domain.PlanDesignVerification, error) {
	saved, err := decodeSavedPlanSpec(plan)
	if err != nil || saved.Research == nil {
		return nil, err
	}
	return s.verifySavedPlanSnapshot(ctx, plan, saved, slots, runs)
}

// A retry can replace slot bindings after the read lock is released. Project
// each arm from the captured slots and runs before reading config files.
func (s *researchService) verifySavedPlanSnapshot(ctx context.Context, plan domain.Plan, saved domain.SavedPlanSpec, slots []domain.PlanSlot, runs []domain.Run) (*domain.PlanDesignVerification, error) {
	if !saved.HasArms() {
		return s.verifyPlanObservedWithSpec(ctx, plan, saved, runs, true, nil, nil)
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
	return compare.VerifyPlanObservedObservations(saved.PlanSpec, observations, nil, findings, false), nil
}

func (h *Hub) experimentCurrentNames(ctx context.Context, experimentID string, report any) (*domain.CurrentNames, error) {
	exp, err := h.store.GetExperimentByID(ctx, experimentID)
	if err != nil {
		return nil, err
	}
	return reportCurrentNames(ctx, h.store, exp, report)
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

func (h *Hub) planSubmission(ctx context.Context, plan domain.Plan, existed bool) (transport.SubmitPlanResponse, error) {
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
	result.Warnings = planSpecWarnings(saved.PlanSpec)
	result.Warnings = append(result.Warnings, h.capacityWarnings(ctx, result.Runs)...)
	if saved.Research != nil {
		dv, err := h.research().verifySavedPlanSnapshot(ctx, detail.Plan, saved, detail.Slots, detail.Runs)
		if err != nil {
			return result, err
		}
		result.DesignVerification = dv
		drifts, err := h.research().specBaselineDrifts(ctx, detail.Plan.ExperimentID, detail.Plan.ID, saved.PlanSpec, saved.Variants, nil)
		if err != nil {
			return result, err
		}
		preSubmit := compare.VerifyPlanPreSubmit(saved.PlanSpec, drifts)
		result.Warnings = append(result.Warnings, compare.FormatDesignWarnings(preSubmit)...)
	}
	result.CurrentNames, err = h.experimentCurrentNames(ctx, detail.Plan.ExperimentID, result)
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
		Scope: domain.RunScopeMatrix, Status: domain.RunStatusQueued, Priority: domain.DefaultRunPriority,
		StepName: step.Name, Kind: step.EffectiveKind(), Command: step.Command,
		GPUMemoryMiB: step.GPUMemoryMiB,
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
			run.Command = domain.AssembleArmCommand(step.Command, arm.ExtraArgs[step.Name])
			maps.Copy(vars, arm.Vars)
		}
		run.MatrixVars = vars
		v := spec.Variants[slot.VariantID]
		run.VariantID, run.VariantRevision = v.ID, &v.Revision
		run.SnapshotCommit, run.CodeTreeHash = v.SnapshotCommit, v.CodeTreeHash
	}
	err := prepareRunIdentity(&run, key, spec.Config, spec.Inputs, step.VenvPath, mergeEnv(spec.Config.Env, step.Env), bindings)
	return run, err
}

func (h *Hub) AdvancePlans(ctx context.Context) error {
	h.reconcileMu.Lock()
	defer h.reconcileMu.Unlock()
	return h.advancePlansLocked(ctx)
}

// advancePlansLocked requires h.reconcileMu.Lock.
func (h *Hub) advancePlansLocked(ctx context.Context) error {
	return h.advancePlansForPassLocked(ctx, make(planSpecs))
}

// advancePlansForPassLocked requires h.reconcileMu.Lock.
func (h *Hub) advancePlansForPassLocked(ctx context.Context, specs planSpecs) error {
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
			advanceErr = errors.Join(advanceErr, fmt.Errorf("advance plan %s: %w", plan.ID, err))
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
					case errors.Is(err, errRetryDeferred):
						// Completion dirties plans again. Other slots can progress now.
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
			step, err := planStep(spec, slot.StepName)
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

func planStep(spec domain.SavedPlanSpec, name string) (domain.PlanStepSpec, error) {
	i := slices.IndexFunc(spec.Steps, func(step domain.PlanStepSpec) bool { return step.Name == name })
	if i < 0 {
		return domain.PlanStepSpec{}, fmt.Errorf("%w: step %q in saved plan", domain.ErrNotFound, name)
	}
	return spec.Steps[i], nil
}

func slotDependencies(deps []domain.PlanSlotDep) map[string][]domain.PlanSlotDep {
	bySlot := make(map[string][]domain.PlanSlotDep)
	for _, dep := range deps {
		bySlot[dep.SlotID] = append(bySlot[dep.SlotID], dep)
	}
	return bySlot
}

func (h *Hub) planSlotInputs(ctx context.Context, slot domain.PlanSlot, step domain.PlanStepSpec, slots map[string]domain.PlanSlot, deps []domain.PlanSlotDep) ([]domain.UpstreamBinding, []domain.RunDep, error) {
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
				if !slices.ContainsFunc(locations, func(loc domain.ArtifactLocation) bool {
					return loc.State == domain.ArtifactLocationStatePresent
				}) {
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
	if !spec.Scheduling.ShouldReuseCompleted() {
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
		if !slices.ContainsFunc(copies, func(loc domain.ArtifactLocation) bool { return loc.State == domain.ArtifactLocationStatePresent }) {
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

// The idempotency key ignores placement, so a slot may attach to an unfinished run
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
	if haveGPUs == step.GPUs && within && (run.Scope == domain.RunScopePlan) == (step.EffectiveScope() == domain.PlanSlotScopePlan) {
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

// bindPlanSlotLocked requires h.reconcileMu.Lock.
func (h *Hub) bindPlanSlotLocked(ctx context.Context, plan domain.Plan, spec domain.SavedPlanSpec, slot domain.PlanSlot, step domain.PlanStepSpec, slots map[string]domain.PlanSlot, deps []domain.PlanSlotDep) (bool, error) {
	bindings, runDeps, err := h.planSlotInputs(ctx, slot, step, slots, deps)
	if errors.Is(err, domain.ErrNotFound) {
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
	if run.Scope == domain.RunScopePlan && !reuse {
		// Check the collected inputs before a run exists. A run bound to an
		// unreadable manifest would stay queued and fail again on every pass.
		if manifest, err = h.buildUpstreamManifest(ctx, run, runDeps); errors.Is(err, domain.ErrNotFound) {
			return h.blockPlanSlotLocked(ctx, slot, err)
		} else if err != nil {
			return false, err
		}
	}
	bound, reused, err := h.store.BindSlotRun(ctx, store.BindSlotRunParams{SlotID: slot.ID, Run: run, ReuseCompleted: reuse, ReuseRunID: candidate.ID, Deps: runDeps})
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
		if _, err := h.runMetadata(ctx, bound, plan); err != nil {
			return true, err
		}
	}
	if bound.Scope == domain.RunScopePlan && !reused {
		_, err = h.saveUpstreamManifest(bound.ID, manifest)
	}
	return true, err
}
