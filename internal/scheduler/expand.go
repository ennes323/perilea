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
	for _, axis := range slices.Sorted(maps.Keys(spec.Matrix)) {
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
				result.Slots = append(result.Slots, ExpandedSlot{
					Slot: slot, Step: step, VariantName: cand.name, MatrixVars: maps.Clone(cell),
				})
				slotsByStep[step.Name] = append(slotsByStep[step.Name], slot.ID)
				key := cellKey{step.Name, cand.key, matrixKeys[i]}
				slotsByCell[key] = append(slotsByCell[key], slot.ID)
			}
		}
	}

	deps := make(map[domain.PlanSlotDep]struct{})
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
		for _, expr := range expanded.Step.After {
			step, allCells, _ := domain.ParseAfterDep(expr)
			addDeps(step, allCells, "", "")
		}
		for alias, ref := range expanded.Step.Uses {
			step, artifact, _ := domain.ParseUseRef(ref)
			addDeps(step, false, alias, artifact)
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
