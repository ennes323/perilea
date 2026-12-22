package compare

import (
	"fmt"
	"strings"
	"text/tabwriter"

	"github.com/ennes323/perilea/internal/domain"
)

// FormatTable renders an aggregate report for human-readable CLI output.
func FormatTable(report domain.CompareReport) string {
	var output strings.Builder
	table := tabwriter.NewWriter(&output, 0, 0, 2, ' ', 0)
	fmt.Fprint(table, "Variant\tSucceeded")
	for _, name := range report.MetricNames {
		fmt.Fprintf(table, "\t%s", name)
	}
	fmt.Fprintln(table)
	for _, row := range report.Rows {
		fmt.Fprintf(table, "%s@r%d\t%d", row.VariantName, row.Revision, row.SucceededCount)
		for _, name := range report.MetricNames {
			stat, found := row.Metrics[name]
			if !found {
				fmt.Fprint(table, "\t—")
				continue
			}
			fmt.Fprintf(table, "\t%.6g ± %.6g", stat.Mean, stat.Std)
			if report.BaselineVariant != "" && stat.Delta != nil {
				fmt.Fprintf(table, " (Δ %+.6g)", *stat.Delta)
			}
		}
		fmt.Fprintln(table)
	}
	table.Flush()
	if len(report.Warnings) > 0 {
		fmt.Fprintln(&output, "\nWarnings")
		for _, warning := range report.Warnings {
			fmt.Fprintf(&output, "- %s", warning.Kind)
			if warning.VariantName != "" {
				fmt.Fprintf(&output, " (%s)", warning.VariantName)
			}
			fmt.Fprintf(&output, " %s", warning.Message)
			if len(warning.RunIDs) > 0 {
				fmt.Fprintf(&output, " [runs %s]", strings.Join(warning.RunIDs, ", "))
			}
			fmt.Fprintln(&output)
		}
	}
	return output.String()
}
