package domain

import (
	"errors"
	"time"
)

// StatusSelector identifies the requested scope, including an unresolved positional target.
type StatusSelector struct {
	ExperimentName string
	PlanID         string
	RunID          string
	Target         string
}

// ResolveStatus preserves run, plan, experiment precedence on older Hubs that
// ignore Target. Only a global response to a targeted query requires probes.
func ResolveStatus(req StatusSelector, get func(StatusSelector) (StatusSummary, error)) (StatusSummary, error) {
	summary, err := get(req)
	if req.Target == "" || err != nil || summary.Scope != "global" {
		return summary, err
	}
	for _, probe := range []StatusSelector{{RunID: req.Target}, {PlanID: req.Target}, {ExperimentName: req.Target}} {
		summary, err = get(probe)
		if !errors.Is(err, ErrNotFound) {
			break
		}
	}
	return summary, err
}

// HealthSummaryLevel is the top-level diagnostic indicator returned by status.
type HealthSummaryLevel string

const (
	HealthSummaryOK       HealthSummaryLevel = "OK"
	HealthSummaryWarn     HealthSummaryLevel = "WARN"
	HealthSummaryFinished HealthSummaryLevel = "FINISHED"
)

func (h HealthSummaryLevel) Valid() bool {
	return h == HealthSummaryOK || h == HealthSummaryWarn || h == HealthSummaryFinished
}

// NodeStatusSummary summarizes one Worker node's live status and GPU utilization.
type NodeStatusSummary struct {
	NodeID             string     `json:"node_id"`
	Name               string     `json:"name"`
	Mode               NodeMode   `json:"mode"`
	Status             NodeStatus `json:"status"`
	ActiveRuns         int        `json:"active_runs"`
	AllocatedGPUs      int        `json:"allocated_gpus"`
	TotalGPUs          int        `json:"total_gpus"`
	SharedGPUs         int        `json:"shared_gpus,omitempty"`
	AllocatedGPUMemMiB int64      `json:"allocated_gpu_mem_mib,omitempty"`
	TotalGPUMemMiB     int64      `json:"total_gpu_mem_mib,omitempty"`
	LastHeartbeat      *time.Time `json:"last_heartbeat,omitempty"`
}

// PlanStatusSummary summarizes one Plan's slot completion and active diagnostics.
type PlanStatusSummary struct {
	PlanID          string       `json:"plan_id"`
	ExperimentID    string       `json:"experiment_id"`
	Name            string       `json:"name,omitempty"`
	Status          PlanStatus   `json:"status"`
	TotalSlots      int          `json:"total_slots"`
	PendingSlots    int          `json:"pending_slots"`
	ActiveSlots     int          `json:"active_slots"`
	SucceededSlots  int          `json:"succeeded_slots"`
	FailedSlots     int          `json:"failed_slots"`
	BlockedSlots    int          `json:"blocked_slots"`
	CancelledSlots  int          `json:"cancelled_slots"`
	ActiveRunHealth []HealthFlag `json:"active_run_health,omitempty"`
}

// ExperimentStatusSummary summarizes one Experiment's variants, active plans, and runs.
type ExperimentStatusSummary struct {
	ExperimentID  string   `json:"experiment_id"`
	Name          string   `json:"name"`
	CurrentName   string   `json:"current_name,omitempty"`
	Note          string   `json:"note,omitempty"`
	Conclusion    string   `json:"conclusion,omitempty"`
	VariantCount  int      `json:"variant_count"`
	ActivePlans   int      `json:"active_plans"`
	QueuedRuns    int      `json:"queued_runs"`
	RunningRuns   int      `json:"running_runs"`
	SucceededRuns int      `json:"succeeded_runs"`
	FailedRuns    int      `json:"failed_runs"`
	WarningRunIDs []string `json:"warning_run_ids,omitempty"`
}

// StatusSummary is the unified response for global / experiment / plan / run status queries.
type StatusSummary struct {
	Level              HealthSummaryLevel        `json:"level"`
	Scope              string                    `json:"scope"`
	LastSeq            int64                     `json:"last_seq"`
	Diagnostics        []string                  `json:"diagnostics,omitempty"`
	Nodes              []NodeStatusSummary       `json:"nodes,omitempty"`
	Experiments        []ExperimentStatusSummary `json:"experiments,omitempty"`
	Plans              []PlanStatusSummary       `json:"plans,omitempty"`
	Run                *Run                      `json:"run,omitempty"`
	PlanDetail         *Plan                     `json:"plan,omitempty"`
	PlanSlots          []PlanSlot                `json:"plan_slots,omitempty"`
	DesignVerification *PlanDesignVerification   `json:"design_verification,omitempty"`
	CurrentNames       *CurrentNames             `json:"current_names,omitempty"`
}
