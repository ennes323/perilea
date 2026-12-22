package scheduler

import (
	"cmp"
	"slices"
	"strings"

	"github.com/ennes323/perilea/internal/domain"
)

type DAGState struct {
	PlanStatus domain.PlanStatus
	Spec       domain.PlanSpec
	Slots      []domain.PlanSlot
	Deps       []domain.PlanSlotDep
}

type DAGDecision struct {
	ReadySlots     []string
	BlockedSlots   []string
	NextPlanStatus domain.PlanStatus
	AllTerminal    bool
}

func EvaluateDAG(state DAGState) DAGDecision {
	type upstreamProgress struct {
		waiting   int
		succeeded bool
		failed    bool
	}
	statuses := make(map[string]domain.PlanSlotStatus, len(state.Slots))
	pending := make(map[string]*upstreamProgress)
	for _, slot := range state.Slots {
		statuses[slot.ID] = slot.Status
		if slot.Status == domain.PlanSlotStatusPending {
			pending[slot.ID] = &upstreamProgress{}
		}
	}

	dependents := make(map[string][]string)
	for _, dep := range state.Deps {
		progress := pending[dep.SlotID]
		if progress == nil {
			continue
		}
		switch statuses[dep.DependsOnSlotID] {
		case domain.PlanSlotStatusSucceeded:
			progress.succeeded = true
		case domain.PlanSlotStatusFailed, domain.PlanSlotStatusBlocked, domain.PlanSlotStatusCancelled:
			progress.failed = true
		default:
			progress.waiting++
			dependents[dep.DependsOnSlotID] = append(dependents[dep.DependsOnSlotID], dep.SlotID)
		}
	}

	stepOrder := make(map[string]int, len(state.Spec.Steps))
	runPartial := make(map[string]bool, len(state.Spec.Steps))
	for i, step := range state.Spec.Steps {
		stepOrder[step.Name] = i
		runPartial[step.Name] = step.EffectiveOnUpstreamFailure() == domain.OnUpstreamFailureRunPartial
	}
	slots := slices.Clone(state.Slots)
	slices.SortFunc(slots, func(a, b domain.PlanSlot) int {
		return cmp.Or(
			cmp.Compare(stepOrder[a.StepName], stepOrder[b.StepName]),
			strings.Compare(a.VariantKey, b.VariantKey),
			strings.Compare(a.MatrixKey, b.MatrixKey),
			strings.Compare(a.ID, b.ID),
		)
	})

	var resolved []domain.PlanSlot
	slotByID := make(map[string]domain.PlanSlot, len(pending))
	for _, slot := range slots {
		if progress := pending[slot.ID]; progress != nil {
			slotByID[slot.ID] = slot
			if progress.waiting == 0 {
				resolved = append(resolved, slot)
			}
		}
	}
	ready := make(map[string]bool)
	for i := 0; i < len(resolved); i++ {
		slot := resolved[i]
		progress := pending[slot.ID]
		if !progress.failed || (slot.Scope == domain.PlanSlotScopePlan && runPartial[slot.StepName] && progress.succeeded) {
			ready[slot.ID] = true
			continue
		}
		statuses[slot.ID] = domain.PlanSlotStatusBlocked
		for _, id := range dependents[slot.ID] {
			downstream := pending[id]
			downstream.failed = true
			downstream.waiting--
			if downstream.waiting == 0 {
				resolved = append(resolved, slotByID[id])
			}
		}
	}

	decision := DAGDecision{NextPlanStatus: state.PlanStatus, AllTerminal: true}
	anyFailure, allCancelled := false, len(slots) > 0
	for _, slot := range slots {
		if ready[slot.ID] {
			decision.ReadySlots = append(decision.ReadySlots, slot.ID)
		}
		status := statuses[slot.ID]
		if slot.Status == domain.PlanSlotStatusPending && status == domain.PlanSlotStatusBlocked {
			decision.BlockedSlots = append(decision.BlockedSlots, slot.ID)
		}
		switch status {
		case domain.PlanSlotStatusFailed, domain.PlanSlotStatusBlocked:
			anyFailure = true
		case domain.PlanSlotStatusSucceeded, domain.PlanSlotStatusCancelled:
		default:
			decision.AllTerminal = false
		}
		allCancelled = allCancelled && status == domain.PlanSlotStatusCancelled
	}
	if decision.AllTerminal && state.PlanStatus != domain.PlanStatusPaused && state.PlanStatus != domain.PlanStatusCancelled {
		switch {
		case anyFailure:
			decision.NextPlanStatus = domain.PlanStatusFailed
		case allCancelled:
			decision.NextPlanStatus = domain.PlanStatusCancelled
		default:
			decision.NextPlanStatus = domain.PlanStatusCompleted
		}
	}
	return decision
}

func ReopenForRetry(slots []domain.PlanSlot, deps []domain.PlanSlotDep, targetSlotID string) []string {
	blocked := make(map[string]bool)
	for _, slot := range slots {
		if slot.Status == domain.PlanSlotStatusBlocked {
			blocked[slot.ID] = true
		}
	}
	dependents := make(map[string][]string)
	for _, dep := range deps {
		dependents[dep.DependsOnSlotID] = append(dependents[dep.DependsOnSlotID], dep.SlotID)
	}
	var reopened []string
	queue := []string{targetSlotID}
	visited := map[string]bool{targetSlotID: true}
	for i := 0; i < len(queue); i++ {
		for _, id := range dependents[queue[i]] {
			if visited[id] {
				continue
			}
			visited[id] = true
			queue = append(queue, id)
			if blocked[id] {
				reopened = append(reopened, id)
			}
		}
	}
	slices.Sort(reopened)
	return reopened
}
