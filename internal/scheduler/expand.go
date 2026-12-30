package scheduler

import (
	"cmp"
	"fmt"
	"maps"
	"slices"
	"strings"

	"github.com/ennes323/perilea/internal/domain"
)

type ExpandedSlot struct {
	Slot        domain.PlanSlot
	Step        domain.PlanStepSpec
	VariantName string
	MatrixVars  map[string]any
}

type ExpandResult struct {
	Slots []ExpandedSlot
	Deps  []domain.PlanSlotDep
}

func Expand(planID string, spec domain.PlanSpec, variantIDs map[string]string) (ExpandResult, error) {
	if err := spec.Validate(); err != nil {
		return ExpandResult{}, err
	}
	// A candidate is one variant of a legacy plan or one Named Arm. Arms may share a code variant,
	// so same-cell dependencies are keyed by variantKey, never by variantID.
	type candidate struct{ name, id, key string }
	var candidates []candidate
	for _, variant := range spec.Variants {
		if variantIDs[variant] == "" {
			return ExpandResult{}, fmt.Errorf("%w: variant %q has no ID", domain.ErrNotFound, variant)
		}
		candidates = append(candidates, candidate{variant, variantIDs[variant], variantIDs[variant]})
	}
	for _, arm := range spec.Arms {
		if variantIDs[arm.Code] == "" {
			return ExpandResult{}, fmt.Errorf("%w: arm %q code variant %q has no ID", domain.ErrNotFound, arm.Name, arm.Code)
		}
		candidates = append(candidates, candidate{arm.Code, variantIDs[arm.Code], domain.PlanArmVariantKey(arm.Name)})
	}

	cells := []map[string]any{{}}
	matrix := spec.Matrix
	if !slices.ContainsFunc(spec.Steps, func(step domain.PlanStepSpec) bool { return step.EffectiveScope() == domain.PlanSlotScopeMatrix }) {
		matrix = nil // Plan-only DAGs have no matrix slots.
	}
	for _, axis := range slices.Sorted(maps.Keys(matrix)) {
		var nextCells []map[string]any
		for _, partial := range cells {
			for _, value := range spec.Matrix[axis] {
				cell := maps.Clone(partial)
				cell[axis] = value
				nextCells = append(nextCells, cell)
			}
		}
		cells = nextCells
	}
	matrixKeys := make([]string, len(cells))
	for i, cell := range cells {
		key, err := domain.CanonicalJSON(cell)
		if err != nil {
			return ExpandResult{}, fmt.Errorf("%w: encode matrix cell: %v", domain.ErrInvalidArgument, err)
		}
		matrixKeys[i] = string(key)
	}

	type cellKey struct {
		step, variantKey, matrix string
	}
	var result ExpandResult
	stepScopes := make(map[string]domain.PlanSlotScope, len(spec.Steps))
	slotsByStep := make(map[string][]string, len(spec.Steps))
	slotsByCell := make(map[cellKey][]string)
	for _, step := range spec.Steps {
		scope := step.EffectiveScope()
		stepScopes[step.Name] = scope
		if scope == domain.PlanSlotScopePlan {
			slot := domain.PlanSlot{
				ID: domain.NewULID(), PlanID: planID, StepName: step.Name,
				Scope: scope, Status: domain.PlanSlotStatusPending,
			}
			result.Slots = append(result.Slots, ExpandedSlot{Slot: slot, Step: step})
			slotsByStep[step.Name] = []string{slot.ID}
			continue
		}
		for _, cand := range candidates {
			for i, cell := range cells {
				slot := domain.PlanSlot{
					ID: domain.NewULID(), PlanID: planID, StepName: step.Name,
					Scope: scope, Status: domain.PlanSlotStatusPending,
					VariantID: cand.id, VariantKey: cand.key, MatrixKey: matrixKeys[i],
				}
				effective := step
				if spec.HasArms() {
					var err error
					effective, err = domain.EffectiveStep(domain.SavedPlanSpec{PlanSpec: spec}, slot)
					if err != nil {
						return ExpandResult{}, err
					}
				}
				result.Slots = append(result.Slots, ExpandedSlot{
					Slot: slot, Step: effective, VariantName: cand.name, MatrixVars: maps.Clone(cell),
				})
				slotsByStep[step.Name] = append(slotsByStep[step.Name], slot.ID)
				key := cellKey{step.Name, cand.key, matrixKeys[i]}
				slotsByCell[key] = append(slotsByCell[key], slot.ID)
			}
		}
	}

	deps := make(map[domain.PlanSlotDep]struct{})
	// Normalize once per step so repeated all(step) expressions cannot
	// multiply the work of expanding the bounded set of edges.
	after := make(map[string]map[string]bool)
	for _, step := range spec.Steps {
		targets := make(map[string]bool)
		for _, expr := range step.After {
			name, all, _ := domain.ParseAfterDep(expr)
			targets[name] = targets[name] || all
		}
		after[step.Name] = targets
	}
	for _, expanded := range result.Slots {
		slot := expanded.Slot
		addDeps := func(step string, allCells bool, alias, artifact string) {
			upstreams := slotsByStep[step]
			if !allCells && slot.Scope == domain.PlanSlotScopeMatrix && stepScopes[step] == domain.PlanSlotScopeMatrix {
				upstreams = slotsByCell[cellKey{step, slot.VariantKey, slot.MatrixKey}]
			}
			for _, upstream := range upstreams {
				deps[domain.PlanSlotDep{
					SlotID: slot.ID, DependsOnSlotID: upstream, Alias: alias, ArtifactName: artifact,
				}] = struct{}{}
			}
		}
		for step, allCells := range after[slot.StepName] {
			addDeps(step, allCells, "", "")
		}
		for alias, ref := range expanded.Step.Uses {
			if use, ok := domain.ParseUseRef(ref); ok && use.Kind == domain.UseRefStep {
				addDeps(use.Step, false, alias, use.Artifact)
			}
		}
	}
	result.Deps = slices.SortedFunc(maps.Keys(deps), func(a, b domain.PlanSlotDep) int {
		return cmp.Or(
			strings.Compare(a.SlotID, b.SlotID),
			strings.Compare(a.DependsOnSlotID, b.DependsOnSlotID),
			strings.Compare(a.Alias, b.Alias),
			strings.Compare(a.ArtifactName, b.ArtifactName),
		)
	})
	return result, nil
}
