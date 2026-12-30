package cli

import (
	"cmp"
	"encoding/json"
	"fmt"
	"io"
	"strings"

	"github.com/ennes323/perilea/internal/domain"
)

func writeMaxRetries(out io.Writer, plan domain.Plan) {
	var spec *struct {
		Scheduling domain.PlanSchedulingSpec `json:"scheduling"`
	}
	if json.Unmarshal(plan.Spec, &spec) == nil && spec != nil {
		fmt.Fprintf(out, "max_retries: %d\n", spec.Scheduling.MaxRetries)
	}
}

func writeSlots(out io.Writer, slots []domain.PlanSlot) {
	for _, slot := range slots {
		fmt.Fprintf(out, "%s\t%s\t%s\t%s", slot.ID, slot.StepName, slot.Status, slot.CurrentRunID)
		if arm, ok := domain.ParsePlanArmVariantKey(slot.VariantKey); ok {
			fmt.Fprintf(out, "\tarm=%s", arm)
		}
		fmt.Fprintln(out)
	}
}

func writeStatus(out io.Writer, report domain.StatusSummary) {
	fmt.Fprintf(out, "%s %s (last_seq %d)\n", report.Level, report.Scope, report.LastSeq)
	for _, node := range report.Nodes {
		fmt.Fprintf(out, "Node %s: %s, GPUs %d/%d allocated, %d active runs",
			node.Name, node.Status, node.AllocatedGPUs, node.TotalGPUs, node.ActiveRuns)
		if node.TotalGPUMemMiB > 0 && (node.AllocatedGPUMemMiB > 0 || node.SharedGPUs > 0) {
			fmt.Fprintf(out, ", VRAM %d/%d MiB reserved", node.AllocatedGPUMemMiB, node.TotalGPUMemMiB)
			if node.SharedGPUs > 0 {
				fmt.Fprintf(out, " (%d shared)", node.SharedGPUs)
			}
		}
		fmt.Fprintln(out)
	}
	for _, exp := range report.Experiments {
		fmt.Fprintf(out, "Experiment %s: %d variants, %d active plans, runs %d queued / %d running / %d succeeded / %d failed\n",
			cmp.Or(exp.CurrentName, exp.Name), exp.VariantCount, exp.ActivePlans, exp.QueuedRuns, exp.RunningRuns, exp.SucceededRuns, exp.FailedRuns)
		if exp.Note != "" {
			fmt.Fprintf(out, "  Note: %s\n", exp.Note)
		}
		if exp.Conclusion != "" {
			fmt.Fprintf(out, "  Conclusion: %s\n", exp.Conclusion)
		}
		for _, runID := range exp.WarningRunIDs {
			fmt.Fprintf(out, "  Run with warnings: %s\n", runID)
		}
	}
	for _, plan := range report.Plans {
		fmt.Fprintf(out, "Plan %s: %s, %d slots (%d pending / %d active / %d succeeded / %d failed / %d blocked / %d cancelled)\n",
			plan.PlanID, plan.Status, plan.TotalSlots, plan.PendingSlots, plan.ActiveSlots, plan.SucceededSlots,
			plan.FailedSlots, plan.BlockedSlots, plan.CancelledSlots)
		for _, flag := range plan.ActiveRunHealth {
			fmt.Fprintf(out, "  Run health: %s\n", flag)
		}
	}
	if plan := report.PlanDetail; plan != nil {
		if len(report.Plans) == 0 {
			fmt.Fprintf(out, "Plan %s: %s\n", plan.ID, plan.Status)
		}
		writeMaxRetries(out, *plan)
	}
	writeSlots(out, report.PlanSlots)
	if run := report.Run; run != nil {
		fmt.Fprintf(out, "Run %s: %s", run.ID, run.Status)
		switch run.Status {
		case domain.RunStatusFailed, domain.RunStatusCancelled, domain.RunStatusLost, domain.RunStatusBlocked:
			if run.ExitCode != nil {
				fmt.Fprintf(out, " exit=%d", *run.ExitCode)
			}
			if run.TermSignal != "" {
				fmt.Fprintf(out, " signal=%s", run.TermSignal)
			}
			if run.FailureReason != "" {
				fmt.Fprintf(out, " reason=%s", run.FailureReason)
			}
			fmt.Fprintf(out, "\n  logs: perilea logs %s\n", run.ID)
		default:
			fmt.Fprintln(out)
			if run.FailureReason != "" {
				fmt.Fprintf(out, "  Failure: %s\n", run.FailureReason)
			}
		}
		for _, flag := range run.HealthFlags {
			fmt.Fprintf(out, "  Run health: %s\n", flag)
		}
		for _, warning := range run.Warnings {
			fmt.Fprintf(out, "  Warning: %s\n", warning)
		}
	}
	for _, diagnostic := range report.Diagnostics {
		fmt.Fprintf(out, "Diagnostic: %s\n", diagnostic)
	}
}

func writeDesignVerification(out io.Writer, dv *domain.PlanDesignVerification, names *domain.CurrentNames, armPlan bool) {
	fmt.Fprintf(out, "Design verification: %s (%s, checked %d runs, config reported %d, unverified %d",
		dv.Status, dv.Phase, dv.CheckedRuns, dv.ConfigReported, dv.ConfigUnverified)
	switch {
	case dv.CellsTotal == 0:
	case dv.CellsConfigReported == dv.CellsTotal:
		fmt.Fprintf(out, ", cells %d/%d config reported", dv.CellsConfigReported, dv.CellsTotal)
	default:
		fmt.Fprintf(out, ", cells %d/%d reported, %d unverified", dv.CellsConfigReported, dv.CellsTotal, dv.CellsConfigUnverified)
	}
	fmt.Fprintln(out, ")")
	writeField(out, "  ", "Hypothesis", dv.Hypothesis)
	baseline := dv.Baseline
	if !armPlan {
		baseline = names.VariantName(baseline)
	}
	writeField(out, "  ", "Baseline", baseline)
	writeField(out, "  ", "Follows judgment", dv.FollowsJudgmentID)
	writeField(out, "  ", "Primary metric", dv.PrimaryMetric)
	writeField(out, "  ", "Required metrics", strings.Join(dv.RequiredMetrics, ", "))
	writeField(out, "  ", "Side-effect metrics", strings.Join(dv.SideEffectMetrics, ", "))

	if len(dv.Findings) > 0 {
		fmt.Fprintln(out, "  Findings:")
	}
	for _, finding := range dv.Findings {
		variant := finding.VariantName
		// An arm plan finding without an arm holds the baseline arm label here.
		if !armPlan || finding.ArmName != "" {
			variant = names.VariantName(variant)
		}
		fmt.Fprintf(out, "    [%s]", finding.Kind)
		for _, field := range []struct{ label, value string }{
			{"variant", variant}, {"arm", finding.ArmName}, {"group", valuesLabel(finding.GroupValues)},
			{"step", finding.StepName}, {"run", finding.RunID},
			{"key", finding.Key}, {"expected", finding.Expected}, {"observed", finding.Observed},
		} {
			if field.value != "" {
				fmt.Fprintf(out, " %s=%s", field.label, field.value)
			}
		}
		// A baseline drift message carries a multi-line diff stat.
		fmt.Fprintf(out, ": %s\n", strings.ReplaceAll(finding.Message, "\n", "\n      "))
	}

	if len(dv.AcceptanceResults) > 0 {
		fmt.Fprintln(out, "  Acceptance:")
	}
	for _, result := range dv.AcceptanceResults {
		criterion := result.Criterion
		fmt.Fprintf(out, "    [%s]", result.Status)
		if result.VariantName != "" {
			fmt.Fprintf(out, " variant=%s", names.VariantName(result.VariantName))
		}
		if result.ArmName != "" {
			fmt.Fprintf(out, " arm=%s", result.ArmName)
		}
		if group := valuesLabel(result.GroupValues); group != "" {
			fmt.Fprintf(out, " group=%s", group)
		}
		if criterion.StepName != "" {
			fmt.Fprintf(out, " step=%s", criterion.StepName)
		}
		fmt.Fprintf(out, " %s %s %g", criterion.Metric, criterion.Comparator, criterion.Threshold)
		observed := "observed"
		if criterion.AgainstBaseline {
			// The observed value of a baseline criterion is the difference from the baseline.
			fmt.Fprint(out, " against baseline")
			observed = "delta"
		}
		if result.ObservedValue != nil {
			fmt.Fprintf(out, " %s=%g", observed, *result.ObservedValue)
		}
		if result.BaselineValue != nil {
			fmt.Fprintf(out, " baseline=%g", *result.BaselineValue)
		}
		fmt.Fprintf(out, ": %s\n", result.Message)
		writeConditions(out, "      ", criterion.Condition, result.ConditionStatus, result.ObservedConditions)
	}
}

// writeConditions prints the measurement condition of a metric and omits it when nothing is declared or observed.
func writeConditions(out io.Writer, indent string, required map[string]any, status string, observed []string) {
	var parts []string
	if status != "" {
		parts = append(parts, "status "+status)
	}
	if len(required) > 0 {
		parts = append(parts, "required "+compactJSON(required))
	}
	if len(observed) > 0 {
		parts = append(parts, "observed "+strings.Join(observed, ", "))
	}
	if len(parts) > 0 {
		fmt.Fprintf(out, "%sCondition: %s\n", indent, strings.Join(parts, "; "))
	}
}
