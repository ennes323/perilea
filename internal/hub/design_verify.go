package hub

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"

	"github.com/ennes323/perilea/internal/compare"
	"github.com/ennes323/perilea/internal/domain"
)

func researchHasConditionCriteria(r *domain.PlanResearchSpec) bool {
	if r == nil {
		return false
	}
	for _, c := range r.AcceptanceCriteria {
		if len(c.Condition) > 0 {
			return true
		}
	}
	return false
}

func researchNeedsConfigs(r *domain.PlanResearchSpec) bool {
	if r == nil {
		return false
	}
	if len(r.ChangedVars) > 0 || len(r.ChangedVarsByArm) > 0 || len(r.ControlledVars) > 0 {
		return true
	}
	return researchHasConditionCriteria(r)
}

func (s *researchService) verifyPlanPreSubmit(ctx context.Context, experimentID string, spec domain.PlanSpec) (*domain.PlanDesignVerification, error) {
	if spec.Research == nil {
		return nil, nil
	}
	drifts, err := s.specBaselineDrifts(ctx, experimentID, "", spec, nil, nil)
	if err != nil {
		return nil, err
	}
	return verifyPreSubmitBudget(spec, drifts)
}

func (s *researchService) verifyPlanObservedWithSpec(ctx context.Context, plan domain.Plan, saved domain.SavedPlanSpec, runs []domain.Run, loadConfigs bool, cache *briefCache) (*domain.PlanDesignVerification, error) {
	spec := saved.PlanSpec
	spec.NormalizeMatrix()
	if spec.Research == nil {
		return nil, nil
	}
	// Archived variants keep the names of historical runs.
	var variants []domain.Variant
	var err error
	if cache != nil {
		variants, err = cache.getAllVariants(ctx, s, plan.ExperimentID)
	} else {
		variants, err = s.store.ListVariants(ctx, plan.ExperimentID, true)
	}
	if err != nil {
		return nil, err
	}
	if spec.HasArms() {
		// Named Arm candidates come from slots, which runs alone do not name. Arm vars always
		// set expected changes, so arm configs always load.
		observations, err := planSlotObservations(ctx, s.store, plan, spec, variantsByID(variants), planCohortID(plan.ID))
		if err != nil {
			return nil, err
		}
		if err := newRunConfigs(s).applyAll(observations); err != nil {
			return nil, err
		}
		findings, err := s.baselineDriftFindings(ctx, plan.ExperimentID, plan.ID, saved, cache)
		if err != nil {
			return nil, err
		}
		return verifyArmObservations(spec, observations, findings)
	}
	var configs map[string]json.RawMessage
	if loadConfigs {
		configs, err = s.loadResolvedConfigs(runs)
		if err != nil {
			return nil, err
		}
	}
	drifts, err := s.specBaselineDrifts(ctx, plan.ExperimentID, plan.ID, spec, saved.Variants, cache)
	if err != nil {
		return nil, err
	}
	return compare.VerifyPlanObserved(spec, variants, runs, configs, drifts), nil
}

// specBaselineDrifts returns the code drift of the plan's research baseline. A Named Arm
// baseline drifts with its code Variant, and its entries carry the arm name.
func (s *researchService) specBaselineDrifts(ctx context.Context, experimentID, excludePlanID string, spec domain.PlanSpec, planVariants map[string]domain.Variant, cache *briefCache) ([]domain.BriefCodeDrift, error) {
	r := spec.Research
	if r == nil || r.Baseline == "" {
		return nil, nil
	}
	code := r.Baseline
	arm, isArm := armByName(spec, r.Baseline)
	if isArm {
		code = arm.Code
	}
	drifts, err := s.planBaselineDriftsCached(ctx, experimentID, excludePlanID, code, r.FollowsJudgmentID, planVariants, cache)
	if isArm {
		for i := range drifts {
			drifts[i].VariantName = r.Baseline
		}
	}
	return drifts, err
}

// baselineDriftFindings returns the baseline drift findings of a saved plan against its pinned variants.
func (s *researchService) baselineDriftFindings(ctx context.Context, experimentID, excludePlanID string, saved domain.SavedPlanSpec, cache *briefCache) ([]domain.DesignFinding, error) {
	drifts, err := s.specBaselineDrifts(ctx, experimentID, excludePlanID, saved.PlanSpec, saved.Variants, cache)
	if err != nil || len(drifts) == 0 {
		return nil, err
	}
	var findings []domain.DesignFinding
	for _, f := range compare.VerifyPlanPreSubmit(saved.PlanSpec, drifts).Findings {
		if f.Kind == domain.DesignFindingBaselineDrifted {
			findings = append(findings, f)
		}
	}
	return findings, nil
}

func (s *researchService) planRuns(ctx context.Context, planID string, saved domain.SavedPlanSpec, cache *briefCache) ([]domain.Run, error) {
	// Named Arm verification loads the slot observations itself. A run-only
	// projection would lose the arm and is never consumed in that branch.
	if saved.HasArms() {
		return nil, nil
	}
	slots, err := s.store.ListPlanSlots(ctx, planID)
	if err != nil {
		return nil, err
	}
	seen := make(map[string]bool, len(slots))
	var ids []string
	for _, slot := range slots {
		if slot.CurrentRunID == "" || seen[slot.CurrentRunID] {
			continue
		}
		seen[slot.CurrentRunID] = true
		ids = append(ids, slot.CurrentRunID)
	}
	if len(ids) == 0 {
		return nil, nil
	}
	runsByID, err := getRunsMap(ctx, s.store, ids, cache)
	if err != nil {
		return nil, err
	}
	runs := make([]domain.Run, 0, len(ids))
	for _, id := range ids {
		run, ok := runsByID[id]
		if !ok {
			return nil, fmt.Errorf("%w: run %q", domain.ErrNotFound, id)
		}
		runs = append(runs, run)
	}
	return runs, nil
}

func (s *researchService) loadResolvedConfigs(runs []domain.Run) (map[string]json.RawMessage, error) {
	configs := make(map[string]json.RawMessage)
	for _, run := range runs {
		if run.Scope != domain.RunScopeMatrix || run.SupersededBy != "" || run.Status != domain.RunStatusSucceeded {
			continue
		}
		data, err := readRunJSON(s.home, run.ID, "resolved_config.json")
		if errors.Is(err, errRunJSONTooLarge) {
			slog.Warn("ignoring resolved_config.json", "run", run.ID, "error", err)
		}
		if errors.Is(err, fs.ErrNotExist) || errors.Is(err, errRunJSONTooLarge) {
			continue // An unreported config leaves the run unverified.
		}
		if err != nil {
			return nil, err
		}
		configs[run.ID] = data
	}
	return configs, nil
}

// Use the followed judgment's evidence when available, otherwise the latest evidence.
// When planVariants is non-empty, drift is checked against the variants frozen at plan submission.
func (s *researchService) planBaselineDriftsCached(ctx context.Context, experimentID, excludePlanID, baseline, followsJudgmentID string, planVariants map[string]domain.Variant, cache *briefCache) ([]domain.BriefCodeDrift, error) {
	if baseline == "" {
		return nil, nil
	}
	var evidence []domain.CompareEvidenceRow
	if followsJudgmentID != "" {
		if cache != nil {
			if rec, found := cache.conclusionByID(followsJudgmentID); found {
				evidence = judgmentRows(rec)
			}
		} else {
			rec, found, err := s.store.FindConclusionByID(ctx, experimentID, followsJudgmentID)
			if err != nil {
				return nil, err
			}
			if found {
				evidence = judgmentRows(rec)
			}
		}
	}
	if evidence == nil {
		if cache != nil {
			evidence = cache.latestEvidenceExcludingPlan(excludePlanID)
		} else if excludePlanID == "" {
			rec, err := s.store.GetLatestEvidenceConclusion(ctx, experimentID)
			if err != nil {
				return nil, err
			}
			if rec != nil {
				evidence = judgmentRows(*rec)
			}
		} else {
			records, err := s.store.ListConclusions(ctx, experimentID, "")
			if err != nil {
				return nil, err
			}
			for i := len(records) - 1; i >= 0; i-- {
				if records[i].Evidence != nil && !judgmentReferencesPlan(records[i], excludePlanID) {
					evidence = judgmentRows(records[i])
					break
				}
			}
		}
	}
	if evidence == nil {
		return nil, nil
	}
	if len(planVariants) == 0 {
		if cache != nil && len(cache.variantsByID) > 0 {
			planVariants = cache.variantsByID
		} else {
			variants, err := s.store.ListVariants(ctx, experimentID, false)
			if err != nil {
				return nil, err
			}
			planVariants = make(map[string]domain.Variant, len(variants))
			for _, v := range variants {
				planVariants[v.ID] = v
			}
		}
	}
	return s.computeBriefCodeDriftCached(ctx, evidence, planVariants, baseline, cache)
}

// The legacy design verifier assumes identical placement across a matrix.
// Count arm-specific GPU slots once here, passing the finding to the verifier
// alongside the other plan findings. Keep the original research for evidence.
func armBudget(spec domain.PlanSpec, findings []domain.DesignFinding) (domain.PlanSpec, []domain.DesignFinding, error) {
	if !spec.HasArmResources() || spec.Research == nil || spec.Research.ResourceBudget == nil || spec.Research.ResourceBudget.MaxGPURuns <= 0 {
		return spec, findings, nil
	}
	// Admission bounds the entire expanded plan to 10,000 slots.
	cells := 1
	for _, axis := range spec.Matrix {
		cells *= len(axis)
	}
	gpu := 0
	for _, step := range spec.Steps {
		if step.EffectiveScope() == domain.PlanSlotScopePlan {
			if step.GPUs > 0 {
				gpu++
			}
			continue
		}
		for _, arm := range spec.Arms {
			effective, err := domain.EffectiveStep(domain.SavedPlanSpec{PlanSpec: spec}, domain.PlanSlot{StepName: step.Name, VariantKey: domain.PlanArmVariantKey(arm.Name)})
			if err != nil {
				return spec, nil, err
			}
			if effective.GPUs > 0 {
				gpu += cells
			}
		}
	}
	research := *spec.Research
	budget := *research.ResourceBudget
	if max := budget.MaxGPURuns; gpu > max {
		findings = append(findings, domain.DesignFinding{Phase: "pre_submit", Kind: domain.DesignFindingResourceBudgetExceeded, Key: "max_gpu_runs", Expected: fmt.Sprint(max), Observed: fmt.Sprint(gpu), Message: fmt.Sprintf("plan requires %d slots exceeding max_gpu_runs of %d", gpu, max)})
	}
	budget.MaxGPURuns = 0
	research.ResourceBudget = &budget
	spec.Research = &research
	return spec, findings, nil
}

func verifyPreSubmitBudget(spec domain.PlanSpec, drifts []domain.BriefCodeDrift) (*domain.PlanDesignVerification, error) {
	spec, findings, err := armBudget(spec, nil)
	if err != nil {
		return nil, err
	}
	v := compare.VerifyPlanPreSubmit(spec, drifts)
	if len(findings) > 0 {
		v.Findings = append(v.Findings, findings...)
		v.Status = domain.DesignVerificationMismatch
	}
	return v, nil
}

func verifyArmObservations(spec domain.PlanSpec, observations []compare.Observation, findings []domain.DesignFinding) (*domain.PlanDesignVerification, error) {
	spec, findings, err := armBudget(spec, findings)
	if err != nil {
		return nil, err
	}
	return compare.VerifyPlanObservedObservations(spec, observations, nil, findings, false), nil
}
