package cli

import (
	"fmt"
	"io"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/ennes323/perilea/internal/domain"
)

func writeBrief(out io.Writer, report domain.BriefReport) {
	exp, names := report.Experiment, report.CurrentNames
	fmt.Fprintf(out, "Experiment %s (%s)\n", exp.DisplayName(), exp.ID)
	writeField(out, "  ", "Note", exp.Note)
	writeField(out, "  ", "Conclusion", exp.Conclusion)
	if variant := report.Variant; variant != nil {
		fmt.Fprintf(out, "Variant %s@r%d (%s)\n", variant.DisplayName(), variant.Revision, variant.ID)
		writeField(out, "  ", "Note", variant.Note)
		writeField(out, "  ", "Conclusion", variant.Conclusion)
	}

	// A summary points into history. A legacy conclusion has no ID, and
	// a targeted lookup contains one recorded judgment without a latest pointer.
	judgment := report.LatestJudgment
	if judgment == nil {
		for i := range report.History {
			if report.History[i].Record.ID == report.LatestJudgmentID {
				judgment = &report.History[i]
				break
			}
		}
	}
	selected := judgment == nil && report.LatestJudgmentID == "" && len(report.History) == 1
	label := "Latest judgment"
	if selected {
		label, judgment = "Selected judgment", &report.History[0]
	}
	if judgment != nil {
		fmt.Fprintf(out, "%s: %s\n", label, judgmentName(*judgment))
		writeJudgment(out, *judgment, names)
	} else if report.LatestJudgmentID != "" {
		fmt.Fprintf(out, "Latest judgment: %s\n", report.LatestJudgmentID)
	} else {
		fmt.Fprintln(out, "Latest judgment: none")
	}

	if !selected && len(report.History) > 0 {
		fmt.Fprintf(out, "History: %d judgments\n", len(report.History))
		for _, judgment := range report.History {
			record := judgment.Record
			fmt.Fprintf(out, "  %s", judgmentName(judgment))
			if record.VariantName != "" {
				fmt.Fprintf(out, " variant=%s", names.VariantName(record.VariantName))
			}
			if record.Decision != "" {
				fmt.Fprintf(out, " decision=%s", record.Decision)
			}
			fmt.Fprintf(out, " evidence=%s\n", evidenceStatus(judgment))
			writeField(out, "    ", "Conclusion", record.Conclusion)
		}
	}

	if len(report.Variants) > 0 {
		fmt.Fprintln(out, "Variants:")
		for _, variant := range report.Variants {
			fmt.Fprintf(out, "  %s@r%d tree=%s", names.VariantName(variant.VariantName), variant.Revision, variant.CodeTreeHash)
			if variant.LatestJudgmentID != "" {
				fmt.Fprintf(out, " judgment=%s", variant.LatestJudgmentID)
			}
			if variant.LatestJudgment != nil && variant.LatestJudgment.Record.Decision != "" {
				fmt.Fprintf(out, " decision=%s", variant.LatestJudgment.Record.Decision)
			}
			if variant.EvidenceStatus != "" {
				fmt.Fprintf(out, " evidence=%s", variant.EvidenceStatus)
			}
			fmt.Fprintln(out)
			writeField(out, "    ", "Note", variant.Note)
			writeField(out, "    ", "Conclusion", variant.Conclusion)
		}
	}
	// Full responses nest these judgments in the variants. A summary
	// carries the same details once in a separate collection.
	writeVariantJudgment := func(j domain.BriefJudgment) {
		fmt.Fprintf(out, "Variant judgment: %s\n", judgmentName(j))
		writeJudgment(out, j, names)
	}
	for _, variant := range report.Variants {
		if variant.LatestJudgment != nil {
			writeVariantJudgment(*variant.LatestJudgment)
		}
	}
	for _, j := range report.VariantJudgments {
		writeVariantJudgment(j)
	}
	writeLineage(out, report.Lineage, names)
	writeLinkedPlans(out, report.LinkedPlans)
	writeOpenQuestions(out, report.OpenQuestions)
}

func writeLineage(out io.Writer, lineage []domain.BriefLineageEntry, names *domain.CurrentNames) {
	if len(lineage) > 0 {
		fmt.Fprintln(out, "Research lineage:")
	}
	for _, entry := range lineage {
		id := entry.JudgmentID
		if id == "" {
			id = "(no ID)"
		}
		fmt.Fprintf(out, "  %s", id)
		for _, field := range []struct{ label, value string }{
			{"variant", names.VariantName(entry.VariantName)}, {"transition", string(entry.Transition)}, {"supersedes", entry.SupersedesJudgmentID},
			{"plan", entry.PlanID}, {"decision", entry.Decision},
		} {
			if field.value != "" {
				fmt.Fprintf(out, " %s=%s", field.label, field.value)
			}
		}
		fmt.Fprintln(out)
		writeField(out, "    ", "Transition reason", entry.TransitionReason)
		writeField(out, "    ", "Follow-up plans", strings.Join(entry.FollowUpPlanIDs, ", "))
	}
}

func writeLinkedPlans(out io.Writer, plans []domain.BriefLinkedPlan) {
	if len(plans) > 0 {
		fmt.Fprintln(out, "Linked plans:")
	}
	for _, plan := range plans {
		fmt.Fprintf(out, "  %s", plan.PlanID)
		if plan.Name != "" {
			fmt.Fprintf(out, " (%s)", plan.Name)
		}
		fmt.Fprintf(out, " status=%s", plan.Status)
		if plan.FollowsJudgmentID != "" {
			fmt.Fprintf(out, " follows_judgment_id=%s", plan.FollowsJudgmentID)
		}
		if plan.DesignVerificationStatus != "" {
			fmt.Fprintf(out, " design_verification=%s", plan.DesignVerificationStatus)
		}
		fmt.Fprintln(out)
		writeField(out, "    ", "design_verification_reason", plan.DesignVerificationReason)
		writeField(out, "    ", "Hypothesis", plan.Hypothesis)
		writeField(out, "    ", "Acceptance", plan.AcceptanceSummary)
	}
}

func writeOpenQuestions(out io.Writer, questions []domain.BriefOpenQuestion) {
	if len(questions) > 0 {
		fmt.Fprintln(out, "Open questions:")
	}
	for _, question := range questions {
		state := "open"
		if question.Resolved {
			state = "resolved"
		}
		fmt.Fprintf(out, "  [%s] %s\n", state, question.Question)
		writeField(out, "    ", "Source judgment", question.SourceJudgmentID)
		writeField(out, "    ", "Addressed by plans", strings.Join(question.AddressedByPlans, ", "))
	}
}

// judgmentName identifies a judgment; a legacy conclusion can lack an ID and a time.
func judgmentName(judgment domain.BriefJudgment) string {
	var parts []string
	if judgment.Legacy {
		parts = append(parts, "legacy conclusion")
	}
	if judgment.Record.ID != "" {
		parts = append(parts, judgment.Record.ID)
	}
	if !judgment.Record.RecordedAt.IsZero() {
		parts = append(parts, judgment.Record.RecordedAt.Format(time.RFC3339))
	}
	return strings.Join(parts, " ")
}

// evidenceStatus reports a legacy conclusion as unrecorded.
func evidenceStatus(judgment domain.BriefJudgment) domain.EvidenceStatus {
	if judgment.Legacy {
		return domain.EvidenceStatusUnrecorded
	}
	return judgment.Record.EvidenceStatus
}

func writeJudgment(out io.Writer, judgment domain.BriefJudgment, names *domain.CurrentNames) {
	record := judgment.Record
	writeField(out, "  ", "Variant", names.VariantName(record.VariantName))
	writeField(out, "  ", "Decision", record.Decision)
	writeField(out, "  ", "Plan", record.PlanID)
	writeField(out, "  ", "Transition", string(record.Transition))
	writeField(out, "  ", "Supersedes", record.SupersedesJudgmentID)
	writeField(out, "  ", "Transition reason", record.TransitionReason)
	writeField(out, "  ", "Design verification", string(record.DesignVerificationStatus))
	writeField(out, "  ", "Conclusion", record.Conclusion)
	writeField(out, "  ", "Note", record.Note)
	writeField(out, "  ", "Rationale", record.Rationale)
	writeList(out, "Limitations", record.Limitations)
	writeList(out, "Next questions", record.NextQuestions)
	status := string(evidenceStatus(judgment))
	switch {
	case judgment.Legacy:
		status += " (legacy conclusion; its comparison evidence was not recorded)"
	case record.EvidenceStatus == domain.EvidenceStatusUnrecorded:
		status += " (no comparison evidence is bound to this judgment)"
	}
	writeField(out, "  ", "Evidence status", status)
	writeField(out, "  ", "Evidence ID", record.EvidenceID)
	if record.Evidence != nil {
		writeEvidence(out, *record.Evidence, names)
	}
	interpretation := record.Interpretation
	if interpretation == nil && record.Evidence != nil {
		interpretation = record.Evidence.Interpretation
	}
	if interpretation != nil && len(interpretation.Limitations) > 0 {
		fmt.Fprintf(out, "Frozen interpretation limitations: %d\n", len(interpretation.Limitations))
		writeCompareLimitations(out, "  ", interpretation.Limitations, names)
	}

	for _, ev := range record.MoreEvidence {
		writeField(out, "  ", "Additional evidence", ev.EvidenceID)
		writeEvidence(out, ev, names)
		if ev.Interpretation != nil {
			writeCompareLimitations(out, "  ", ev.Interpretation.Limitations, names)
		}
	}
	if len(judgment.CodeDrift) > 0 {
		fmt.Fprintln(out, "Code drift:")
		for _, drift := range judgment.CodeDrift {
			state := "unchanged"
			if drift.Changed {
				state = "changed"
			}
			fmt.Fprintf(out, "  %s: judged r%d, current r%d, %s\n", names.VariantName(drift.VariantName), drift.JudgedRevision, drift.CurrentRevision, state)
			if drift.Changed && drift.DiffStat != "" {
				for line := range strings.SplitSeq(strings.TrimRight(drift.DiffStat, "\n"), "\n") {
					fmt.Fprintf(out, "    %s\n", line)
				}
			}
		}
	}

	if len(judgment.RunAvailability) > 0 {
		fmt.Fprintln(out, "Run availability:")
		for _, run := range judgment.RunAvailability {
			fmt.Fprintf(out, "  %s %s@r%d", run.RunID, names.VariantName(run.VariantName), run.Revision)
			if run.StepName != "" {
				fmt.Fprintf(out, " step=%s", run.StepName)
			}
			fmt.Fprintf(out, " %s", run.Status)
			if run.SupersededBy != "" {
				fmt.Fprintf(out, " (superseded by %s)", run.SupersededBy)
			}
			fmt.Fprintln(out)
			stored, runDir := "not available", "missing"
			if run.StoredMetricsAvailable {
				stored = "available"
			}
			if run.HubRunDirPresent {
				runDir = "present"
			}
			fmt.Fprintf(out, "    Stored metrics: %s\n    Hub run directory: %s\n", stored, runDir)
			fmt.Fprintf(out, "    Collected files: %s\n", listOrNone(run.CollectedFiles))
			fmt.Fprintf(out, "    Retrievable artifacts: %s\n", listOrNone(run.RetrievableArtifacts))
			fmt.Fprintf(out, "    Missing artifacts: %s\n", listOrNone(run.MissingArtifacts))
		}
	}
}

func writeEvidence(out io.Writer, evidence domain.CompareEvidence, names *domain.CurrentNames) {
	query := evidence.Query
	fmt.Fprintf(out, "Frozen evidence: experiment %s", names.ExperimentName(query.Experiment))
	if query.PlanID != "" {
		fmt.Fprintf(out, ", plan %s", query.PlanID)
	}
	if query.BaselineVariant != "" {
		fmt.Fprintf(out, ", baseline %s", names.VariantName(query.BaselineVariant))
	}
	if query.StepName != "" {
		fmt.Fprintf(out, ", step %s", query.StepName)
	}
	if query.AllRevisions {
		fmt.Fprint(out, ", all revisions")
	}
	if evidence.Version > 0 {
		fmt.Fprintf(out, ", cmp:v%d", evidence.Version)
	}
	if query.Mode != "" {
		fmt.Fprintf(out, ", mode %s", query.Mode)
	}
	if len(query.GroupBy) > 0 {
		fmt.Fprintf(out, ", group by %s", strings.Join(query.GroupBy, ", "))
	}
	if query.BaselineArm != "" {
		fmt.Fprintf(out, ", baseline arm %s", query.BaselineArm)
	}
	if len(query.BaselineValue) > 0 {
		fmt.Fprintf(out, ", baseline value %s", valuesLabel(query.BaselineValue))
	}
	fmt.Fprintln(out)
	showCohorts := cohortsDistinguish(evidence.Cohorts)
	for i, row := range evidence.Rows {
		if showCohorts && (i == 0 || row.CohortID != evidence.Rows[i-1].CohortID) {
			writeCohortHeader(out, "  ", evidence.Cohorts, row.CohortID, names)
		}
		fmt.Fprintf(out, "  %s", candidateLabel(names.VariantName(row.VariantName), row.Revision, row.ArmName, row.ArmVars, row.GroupValues))
		if row.StepName != "" {
			fmt.Fprintf(out, " step=%s", row.StepName)
		}
		fmt.Fprintf(out, " tree=%s succeeded=%d failed=%d active=%d\n",
			row.CodeTreeHash, row.SucceededCount, row.FailedCount, row.ActiveCount)
		metrics := evidence.MetricNames
		if len(metrics) == 0 {
			metrics = slices.Sorted(maps.Keys(row.Metrics))
		}
		for _, metric := range metrics {
			if stat, ok := row.Metrics[metric]; ok {
				fmt.Fprintf(out, "    %s: %s\n", metric, formatStat(stat))
			}
		}
	}
	writeCompareWarnings(out, "  ", evidence.Warnings, names)
	if evidence.Interpretation != nil {
		writeInterpretationBody(out, *evidence.Interpretation, names)
	}
	if evidence.DesignVerification != nil {
		writeDesignVerification(out, evidence.DesignVerification, names, comparesArms(evidence.Cohorts))
	}
}
