package hub

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"

	"github.com/ennes323/perilea/internal/domain"
	"github.com/ennes323/perilea/internal/transport"
)

func (h *Hub) GetStatus(ctx context.Context, req transport.StatusRequest) (domain.StatusSummary, error) {
	h.reconcileMu.RLock()
	var runs []domain.Run
	summary, err := h.statusSnapshotRLocked(ctx, req, &runs)
	h.reconcileMu.RUnlock()
	if err == nil && summary.PlanDetail != nil {
		summary.DesignVerification, err = h.research().verifyPlanSnapshot(ctx, *summary.PlanDetail, summary.PlanSlots, runs)
		if err == nil {
			err = inspectPlan(summary.PlanDetail, runs, summary.DesignVerification)
		}
	}
	if err != nil {
		return summary, err
	}
	// Global status names several experiments, and each entry carries its current name.
	var experimentID string
	switch {
	case summary.Run != nil:
		experimentID = summary.Run.ExperimentID
	case summary.PlanDetail != nil:
		experimentID = summary.PlanDetail.ExperimentID
	case summary.Scope == "experiment":
		experimentID = summary.Experiments[0].ExperimentID
	}
	if experimentID != "" {
		summary.CurrentNames, err = h.experimentCurrentNames(ctx, experimentID, summary)
	}
	return summary, err
}

func (h *Hub) experimentCurrentNames(ctx context.Context, id string, summary domain.StatusSummary) (*domain.CurrentNames, error) {
	if summary.PlanDetail != nil {
		spec, err := decodeSavedPlanSpec(*summary.PlanDetail)
		if err != nil {
			return nil, err
		}
		return h.planCurrentNames(ctx, id, spec, summary.DesignVerification)
	}
	// Run metadata contains IDs only. Experiment summaries display their names.
	for _, exp := range summary.Experiments {
		if exp.ExperimentID == id && exp.CurrentName != "" {
			return &domain.CurrentNames{Experiment: exp.CurrentName}, nil
		}
	}
	return nil, nil
}

// statusSnapshotRLocked requires h.reconcileMu.RLock (or Lock).
func (h *Hub) statusSnapshotRLocked(ctx context.Context, req transport.StatusRequest, planRuns *[]domain.Run) (domain.StatusSummary, error) {
	summary := domain.StatusSummary{Level: domain.HealthSummaryOK, Scope: "global"}
	if (req.Target != "" && (req.RunID != "" || req.PlanID != "" || req.ExperimentName != "")) || (req.RunID != "" && (req.PlanID != "" || req.ExperimentName != "")) ||
		(req.PlanID != "" && req.ExperimentName != "") {
		return summary, fmt.Errorf("%w: specify at most one run, plan, or experiment", domain.ErrInvalidArgument)
	}

	// Use the newest ledger sequence as the cursor for subsequent WaitEvent calls.
	err := h.store.ReaderDB().QueryRowContext(ctx, "SELECT COALESCE(MAX(seq), 0) FROM events").Scan(&summary.LastSeq)
	if err != nil {
		return summary, err
	}
	// Resolve the positional target before doing any per-node work.
	if req.RunID != "" || req.Target != "" {
		id := req.RunID
		if req.Target != "" {
			id = req.Target
		}
		run, lookupErr := h.store.GetRunByID(ctx, id)
		if lookupErr == nil {
			summary.Run = &run
			req.RunID = id
		} else if req.Target == "" || !errors.Is(lookupErr, domain.ErrNotFound) {
			return summary, lookupErr
		} else {
			_, lookupErr = h.store.GetPlanByID(ctx, id)
			if lookupErr == nil {
				req.PlanID = id
			} else if errors.Is(lookupErr, domain.ErrNotFound) {
				req.ExperimentName = id
			} else {
				return summary, lookupErr
			}
		}
	}
	finished := false
	switch {
	case req.RunID != "":
		summary.Scope = "run"
		run := *summary.Run
		addRunDiagnostics(&summary, run)
		finished = run.Status.IsTerminal()
	case req.PlanID != "":
		summary.Scope = "plan"
		detail, err := h.getPlanRLocked(ctx, req.PlanID)
		if err != nil {
			return summary, err
		}
		summary.PlanDetail, summary.PlanSlots = &detail.Plan, detail.Slots
		*planRuns = detail.Runs
		addPlanStatus(&summary, detail)
		finished = planTerminal(detail.Plan.Status)
	case req.ExperimentName != "":
		summary.Scope = "experiment"
		exp, err := h.store.GetExperimentByName(ctx, req.ExperimentName)
		if err != nil {
			return summary, err
		}
		finished, err = h.addExperimentStatus(ctx, &summary, exp)
		if err != nil {
			return summary, err
		}
	default:
		summary.Experiments, err = h.store.ListGlobalExperimentStatus(ctx)
		if err != nil {
			return summary, err
		}
		ids := make([]string, len(summary.Experiments))
		for i, exp := range summary.Experiments {
			ids[i] = exp.ExperimentID
		}
		err = h.store.VisitRunDiagnostics(ctx, ids, func(i int, run domain.Run) {
			addExperimentRun(&summary, &summary.Experiments[i], run)
		})
		if err != nil {
			return summary, err
		}
	}
	var queued []domain.Run
	switch summary.Scope {
	case "run":
		queued = []domain.Run{*summary.Run}
	case "plan":
		queued = *planRuns
	default:
		runs, err := h.store.ListRunsByStatus(ctx, domain.RunStatusQueued)
		if err != nil {
			return summary, err
		}
		ids := make(map[string]bool, len(summary.Experiments))
		for _, exp := range summary.Experiments {
			ids[exp.ExperimentID] = true
		}
		for _, run := range runs {
			if ids[run.ExperimentID] {
				queued = append(queued, run)
			}
		}
	}
	if warnings := h.capacityWarnings(ctx, queued); len(warnings) > 0 {
		summary.Level = domain.HealthSummaryWarn
		summary.Diagnostics = append(summary.Diagnostics, warnings...)
	}
	var filterRuns []domain.Run
	if planRuns != nil {
		filterRuns = *planRuns
	}
	if err := h.addDispatchDiagnostics(ctx, &summary, filterRuns); err != nil {
		return summary, err
	}
	summary.Nodes, err = h.statusNodes(ctx, &summary)
	if err != nil {
		return summary, err
	}
	if summary.Scope == "global" {
		for _, node := range summary.Nodes {
			if node.Status == domain.NodeStatusOffline || node.Status == domain.NodeStatusDegraded {
				summary.Level = domain.HealthSummaryWarn
				summary.Diagnostics = append(summary.Diagnostics, fmt.Sprintf("node %s is %s", node.Name, node.Status))
			}
		}
	}
	if summary.Level == domain.HealthSummaryOK && finished {
		summary.Level = domain.HealthSummaryFinished
	}
	return summary, nil
}

// Diagnostics are transient. Filter the live records, including shared plan
// runs, so a completed run never leaves a stale warning in another scope.
func (h *Hub) addDispatchDiagnostics(ctx context.Context, summary *domain.StatusSummary, planRuns []domain.Run) error {
	h.diagnosticMu.Lock()
	current := maps.Clone(h.diagnostics)
	h.diagnosticMu.Unlock()
	if len(current) == 0 {
		return nil
	}
	ids := make([]string, 0, len(current))
	for key := range current {
		ids = append(ids, key.runID)
	}
	runs, err := h.store.GetRunsByIDs(ctx, ids)
	if err != nil {
		return err
	}
	var extra []string
	for key, diagnostic := range current {
		run, ok := runs[key.runID]
		if !ok || run.Status.IsTerminal() {
			continue
		}
		switch summary.Scope {
		case "run":
			if run.ID != summary.Run.ID {
				continue
			}
		case "plan":
			if !slices.ContainsFunc(planRuns, func(r domain.Run) bool { return r.ID == run.ID }) {
				continue
			}
		default:
			if !slices.ContainsFunc(summary.Experiments, func(e domain.ExperimentStatusSummary) bool { return e.ExperimentID == run.ExperimentID }) {
				continue
			}
		}
		extra = append(extra, fmt.Sprintf("run %s %s: %s", run.ID, key.kind, diagnostic.reason))
	}
	if len(extra) > 0 {
		summary.Level = domain.HealthSummaryWarn
		slices.Sort(extra)
		summary.Diagnostics = append(summary.Diagnostics, extra...)
	}
	return nil
}

func (h *Hub) statusNodes(ctx context.Context, status *domain.StatusSummary) ([]domain.NodeStatusSummary, error) {
	nodes, err := h.ListNodes(ctx)
	if err != nil {
		return nil, err
	}
	ids := make([]string, len(nodes))
	for i, node := range nodes {
		ids[i] = node.ID
	}
	byNode, err := h.store.ListActiveRunsByNodeIDs(ctx, ids)
	if err != nil {
		return nil, err
	}
	lost, err := h.store.ListLostReservations(ctx)
	if err != nil {
		return nil, err
	}
	held := make(map[string][]domain.Run)
	for _, run := range lost {
		held[run.NodeID] = append(held[run.NodeID], run)
		if status.Scope == "global" ||
			status.Run != nil && status.Run.ID == run.ID ||
			status.PlanDetail != nil && status.PlanDetail.ID == run.CreatedByPlanID ||
			status.Scope == "experiment" && status.Experiments[0].ExperimentID == run.ExperimentID {
			status.Diagnostics = append(status.Diagnostics, fmt.Sprintf("lost run %s still reserves node %s GPUs %v pending exit or explicit force_release", run.ID, run.NodeID, run.GPUIDs))
			status.Level = domain.HealthSummaryWarn
		}
	}
	results := make([]domain.NodeStatusSummary, 0, len(nodes))
	for _, node := range nodes {
		var gpus []transport.GPUInfo
		if err := json.Unmarshal(node.GPUs, &gpus); err != nil {
			return nil, fmt.Errorf("node %s GPUs: %w", node.Name, err)
		}
		active := byNode[node.ID]
		summary := domain.NodeStatusSummary{
			NodeID: node.ID, Name: node.Name, Mode: node.Mode, Status: node.Status,
			LastHeartbeat: node.LastHeartbeatAt, TotalGPUs: len(gpus), ActiveRuns: len(active),
		}
		allocated := gpuAllocations(gpus, append(active, held[node.ID]...))
		for _, gpu := range gpus {
			summary.TotalGPUMemMiB += gpu.VRAMTotalMiB
			if gpu.UUID != "" && gpu.UUID != strconv.Itoa(gpu.Index) {
				delete(allocated, strconv.Itoa(gpu.Index))
			}
		}
		summary.AllocatedGPUs = len(allocated)
		totals := gpuTotals(gpus)
		for id, alloc := range allocated {
			if alloc.ActiveRuns > 1 {
				summary.SharedGPUs++
			}
			if summary.TotalGPUMemMiB > 0 {
				reserved := alloc.ReservedMiB
				if alloc.Exclusive || (totals[id] > 0 && reserved > totals[id]) {
					reserved = totals[id]
				}
				summary.AllocatedGPUMemMiB += reserved
			}
		}
		results = append(results, summary)
	}
	return results, nil
}

func (h *Hub) addExperimentStatus(ctx context.Context, summary *domain.StatusSummary, exp domain.Experiment) (bool, error) {
	variants, err := h.store.ListVariants(ctx, exp.ID, false)
	if err != nil {
		return false, err
	}
	plans, err := h.store.ListPlans(ctx, exp.ID)
	if err != nil {
		return false, err
	}
	ids := make([]string, len(plans))
	for i, plan := range plans {
		ids[i] = plan.ID
	}
	byPlan, err := h.store.ListPlanSlotsByPlanIDs(ctx, ids)
	if err != nil {
		return false, err
	}
	var runs []domain.Run
	byID := make(map[string]int)
	err = h.store.VisitRunDiagnostics(ctx, []string{exp.ID}, func(_ int, run domain.Run) {
		byID[run.ID] = len(runs)
		runs = append(runs, run)
	})
	if err != nil {
		return false, err
	}
	result := domain.ExperimentStatusSummary{
		ExperimentID: exp.ID, Name: exp.Name, CurrentName: exp.CurrentName, Note: exp.Note,
		Conclusion: exp.Conclusion, VariantCount: len(variants),
	}
	for _, plan := range plans {
		if !planTerminal(plan.Status) {
			result.ActivePlans++
		}
		slots := byPlan[plan.ID]
		detail := transport.PlanDetailResponse{Plan: plan, Slots: slots}
		for _, slot := range slots {
			if i, ok := byID[slot.CurrentRunID]; ok && !runs[i].Status.IsTerminal() {
				detail.Runs = append(detail.Runs, runs[i])
			}
		}
		addPlanStatus(summary, detail)
	}
	for _, run := range runs {
		addExperimentRun(summary, &result, run)
	}
	summary.Experiments = append(summary.Experiments, result)
	return result.ActivePlans == 0 && result.QueuedRuns == 0 && result.RunningRuns == 0 &&
		(len(runs) > 0 || len(plans) > 0), nil
}

func addExperimentRun(summary *domain.StatusSummary, result *domain.ExperimentStatusSummary, run domain.Run) {
	switch run.Status {
	case domain.RunStatusQueued:
		result.QueuedRuns++
	case domain.RunStatusAssigned, domain.RunStatusPreparing, domain.RunStatusRunning:
		result.RunningRuns++
	case domain.RunStatusSucceeded:
		result.SucceededRuns++
	case domain.RunStatusFailed, domain.RunStatusLost, domain.RunStatusBlocked:
		result.FailedRuns++
	}
	// Counts still include scratch history. Only live scratch issues affect global health.
	if summary.Scope == "global" && run.Scope == domain.RunScopeScratch && run.Status.IsTerminal() {
		return
	}
	if addRunDiagnostics(summary, run) {
		result.WarningRunIDs = append(result.WarningRunIDs, run.ID)
	}
}

func addPlanStatus(summary *domain.StatusSummary, detail transport.PlanDetailResponse) {
	result := domain.PlanStatusSummary{
		PlanID: detail.Plan.ID, ExperimentID: detail.Plan.ExperimentID,
		Name: detail.Plan.Name, Status: detail.Plan.Status, TotalSlots: len(detail.Slots),
	}
	for _, slot := range detail.Slots {
		switch slot.Status {
		case domain.PlanSlotStatusPending:
			result.PendingSlots++
		case domain.PlanSlotStatusActive:
			result.ActiveSlots++
		case domain.PlanSlotStatusSucceeded:
			result.SucceededSlots++
		case domain.PlanSlotStatusFailed:
			result.FailedSlots++
		case domain.PlanSlotStatusBlocked:
			result.BlockedSlots++
		case domain.PlanSlotStatusCancelled:
			result.CancelledSlots++
		}
	}
	for _, run := range detail.Runs {
		if summary.Scope == "plan" {
			addRunDiagnostics(summary, run)
		}
		if !run.Status.IsTerminal() {
			result.ActiveRunHealth = append(result.ActiveRunHealth, run.HealthFlags...)
		}
	}
	slices.Sort(result.ActiveRunHealth)
	result.ActiveRunHealth = slices.Compact(result.ActiveRunHealth)
	if result.Status == domain.PlanStatusFailed || result.FailedSlots != 0 || result.BlockedSlots != 0 {
		summary.Level = domain.HealthSummaryWarn
		summary.Diagnostics = append(summary.Diagnostics,
			fmt.Sprintf("plan %s is %s with %d failed and %d blocked slots", result.PlanID, result.Status, result.FailedSlots, result.BlockedSlots))
	}
	summary.Plans = append(summary.Plans, result)
}

func addRunDiagnostics(summary *domain.StatusSummary, run domain.Run) bool {
	warning := len(run.HealthFlags) != 0 || run.Status == domain.RunStatusFailed ||
		run.Status == domain.RunStatusLost || run.Status == domain.RunStatusBlocked
	if !warning {
		return false
	}
	summary.Level = domain.HealthSummaryWarn
	detail := []string{string(run.Status)}
	for _, flag := range run.HealthFlags {
		detail = append(detail, string(flag))
	}
	if run.FailureReason != "" {
		detail = append(detail, run.FailureReason)
	}
	summary.Diagnostics = append(summary.Diagnostics, fmt.Sprintf("run %s: %s", run.ID, strings.Join(detail, ", ")))
	return true
}
