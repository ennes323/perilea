package cli

import (
	"fmt"
	"io"
	"maps"
	"slices"
	"strings"
	"text/tabwriter"

	"github.com/ennes323/perilea/internal/domain"
)

func writeCompare(out io.Writer, report domain.CompareReport) error {
	var text strings.Builder
	names := report.CurrentNames
	fmt.Fprintf(&text, "Compare %s", names.ExperimentName(report.Experiment))
	if report.PlanID != "" {
		fmt.Fprintf(&text, " (plan %s)", report.PlanID)
	}
	if report.StepName != "" {
		fmt.Fprintf(&text, " (step %s)", report.StepName)
	}
	if report.BaselineVariant != "" {
		fmt.Fprintf(&text, " against %s", names.VariantName(report.BaselineVariant))
	}
	fmt.Fprintln(&text)
	writeField(&text, "", "Evidence ID", report.EvidenceID)
	writeField(&text, "", "Mode", report.Mode)
	writeField(&text, "", "Group by", strings.Join(report.GroupBy, ", "))
	writeField(&text, "", "Baseline arm", report.BaselineArm)
	if len(report.BaselineValue) > 0 {
		writeField(&text, "", "Baseline value", valuesLabel(report.BaselineValue))
	}
	writeField(&text, "", "Residual axes", strings.Join(report.ResidualAxes, ", "))

	showStep := len(report.Rows) > 1 && slices.ContainsFunc(report.Rows[1:], func(row domain.CompareRow) bool {
		return row.StepName != report.Rows[0].StepName
	})
	showCohorts := cohortsDistinguish(report.Cohorts)
	segments := [][]domain.CompareRow{report.Rows}
	if showCohorts && len(report.Rows) > 0 {
		segments = nil
		for start := 0; start < len(report.Rows); {
			end := start + 1
			for end < len(report.Rows) && report.Rows[end].CohortID == report.Rows[start].CohortID {
				end++
			}
			segments = append(segments, report.Rows[start:end])
			start = end
		}
	}
	for _, rows := range segments {
		if showCohorts && len(rows) > 0 {
			writeCohortHeader(&text, "", report.Cohorts, rows[0].CohortID, names)
		}
		writeCompareTable(&text, report, rows, showStep)
	}
	if report.Interpretation != nil {
		writeInterpretation(&text, *report.Interpretation, names)
	}
	if report.DesignVerification != nil {
		writeDesignVerification(&text, report.DesignVerification, names, comparesArms(report.Cohorts))
	}
	writeCompareWarnings(&text, "", report.Warnings, names)
	_, err := io.WriteString(out, text.String())
	return err
}

func writeCompareTable(out io.Writer, report domain.CompareReport, rows []domain.CompareRow, showStep bool) {
	table := tabwriter.NewWriter(out, 0, 4, 2, ' ', 0)
	header := "Variant"
	if slices.ContainsFunc(rows, func(row domain.CompareRow) bool { return row.ArmName != "" || len(row.GroupValues) > 0 }) {
		header = "Candidate"
	}
	fmt.Fprint(table, header)
	if showStep {
		fmt.Fprint(table, "\tStep")
	}
	fmt.Fprint(table, "\tSucceeded")
	for _, metric := range report.MetricNames {
		fmt.Fprintf(table, "\t%s", metric)
	}
	fmt.Fprintln(table)
	for _, row := range rows {
		fmt.Fprint(table, candidateLabel(report.CurrentNames.VariantName(row.VariantName), row.Revision, row.ArmName, row.ArmVars, row.GroupValues))
		if showStep {
			fmt.Fprintf(table, "\t%s", row.StepName)
		}
		fmt.Fprintf(table, "\t%d", row.SucceededCount)
		for _, metric := range report.MetricNames {
			stat, ok := row.Metrics[metric]
			if !ok {
				fmt.Fprint(table, "\t—")
				continue
			}
			fmt.Fprintf(table, "\t%s", formatStat(stat))
		}
		fmt.Fprintln(table)
	}
	table.Flush()
}

// cohortsDistinguish reports whether rows must be shown per cohort: several cohorts, or one that is not the general comparison.
func cohortsDistinguish(cohorts []domain.CompareCohort) bool {
	return len(cohorts) > 1 || len(cohorts) == 1 && cohorts[0].Kind != domain.CompareCohortGeneral
}

// comparesArms reports whether a comparison holds Named Arm cohorts.
func comparesArms(cohorts []domain.CompareCohort) bool {
	return slices.ContainsFunc(cohorts, func(cohort domain.CompareCohort) bool { return len(cohort.Arms) > 0 })
}

// writeCohortHeader describes the cohort a run of rows belongs to. Rows without a known cohort get no header.
func writeCohortHeader(out io.Writer, indent string, cohorts []domain.CompareCohort, cohortID string, names *domain.CurrentNames) {
	i := slices.IndexFunc(cohorts, func(cohort domain.CompareCohort) bool { return cohort.CohortID == cohortID })
	if i < 0 {
		return
	}
	cohort := cohorts[i]
	fmt.Fprintf(out, "%sCohort %s [%s]", indent, cohort.CohortID, cohort.Kind)
	if cohort.PlanID != "" {
		fmt.Fprintf(out, " plan %s", cohort.PlanID)
		if cohort.PlanName != "" {
			fmt.Fprintf(out, " (%s)", cohort.PlanName)
		}
	}
	if len(cohort.GroupBy) > 0 {
		fmt.Fprintf(out, " group by %s", strings.Join(cohort.GroupBy, ", "))
	}
	if len(cohort.ResidualAxes) > 0 {
		fmt.Fprintf(out, " residual axes %s", strings.Join(cohort.ResidualAxes, ", "))
	}
	fmt.Fprintln(out)
	if baseline := cohort.EffectiveBaseline; baseline != nil {
		candidate := baseline.Candidate
		if baseline.ArmName == "" {
			candidate = names.VariantName(candidate)
		}
		variant := names.VariantName(baseline.VariantName)
		if candidate == variant || candidate == baseline.ArmName {
			candidate = ""
		}
		var parts []string
		for _, part := range []string{baseline.Source, candidate, variant, baseline.ArmName, valuesLabel(baseline.Value)} {
			if part != "" {
				parts = append(parts, part)
			}
		}
		fmt.Fprintf(out, "%s  Baseline: %s\n", indent, strings.Join(parts, " "))
	}
	for _, arm := range cohort.Arms {
		fmt.Fprintf(out, "%s  Arm %s\n", indent, candidateLabel(names.VariantName(arm.VariantName), 0, arm.Name, arm.Vars, nil))
	}
}

// valuesLabel renders group or arm values as sorted key=value pairs with JSON values, so "1" and 1 differ.
func valuesLabel(values map[string]any) string {
	pairs := make([]string, 0, len(values))
	for _, key := range slices.Sorted(maps.Keys(values)) {
		pairs = append(pairs, key+"="+compactJSON(values[key]))
	}
	return strings.Join(pairs, ", ")
}

// candidateLabel names a compared candidate. A Named Arm shows its name before its code and vars
// ("focal_g1 (focal@r3, gamma=1)"), a group shows its values before its code ("lr=0.001 (focal@r3)"),
// and a plain variant stays "focal@r3". A zero revision is omitted.
func candidateLabel(variant string, revision int, arm string, armVars, group map[string]any) string {
	code := variant
	if revision > 0 {
		code = fmt.Sprintf("%s@r%d", variant, revision)
	}
	groupLabel := valuesLabel(group)
	if arm == "" {
		if groupLabel == "" {
			return code
		}
		return fmt.Sprintf("%s (%s)", groupLabel, code)
	}
	detail := code
	if vars := valuesLabel(armVars); vars != "" {
		detail += ", " + vars
	}
	label := fmt.Sprintf("%s (%s)", arm, detail)
	if groupLabel != "" {
		label += " [" + groupLabel + "]"
	}
	return label
}

// variantLabel names a compared candidate with its step and cohort when it has them.
func variantLabel(name string, revision int, step, arm string, group map[string]any, cohort string) string {
	label := candidateLabel(name, revision, arm, nil, group)
	if step != "" {
		label += " [" + step + "]"
	}
	if cohort != "" {
		label += " {cohort " + cohort + "}"
	}
	return label
}

func formatStat(stat domain.CompareMetricStat) string {
	text := fmt.Sprintf("%.6g ± %.6g", stat.Mean, stat.Std)
	if stat.Delta != nil {
		text += fmt.Sprintf(" (Δ %+.6g", *stat.Delta)
		if stat.RelDeltaPct != nil {
			text += fmt.Sprintf(", %+.6g%%", *stat.RelDeltaPct)
		}
		text += ")"
	}
	return text
}

func writeCompareWarnings(out io.Writer, indent string, warnings []domain.CompareDriftWarning, names *domain.CurrentNames) {
	for _, warning := range warnings {
		fmt.Fprintf(out, "%sWarning (%s): ", indent, warning.Kind)
		if warning.VariantName != "" {
			fmt.Fprintf(out, "%s: ", names.VariantName(warning.VariantName))
		}
		fmt.Fprint(out, warning.Message)
		if len(warning.RunIDs) > 0 {
			fmt.Fprintf(out, " [%s]", strings.Join(warning.RunIDs, ", "))
		}
		fmt.Fprintln(out)
	}
}
