package cli

import (
	"fmt"
	"io"
	"strings"

	"github.com/ennes323/perilea/internal/domain"
)

func writeInterpretation(out io.Writer, interpretation domain.CompareInterpretation, names *domain.CurrentNames) {
	writeInterpretationBody(out, interpretation, names)
	if len(interpretation.Limitations) > 0 {
		fmt.Fprintln(out, "Limitations:")
		writeCompareLimitations(out, "  ", interpretation.Limitations, names)
	}
}

// writeInterpretationBody prints an interpretation without its limitations.
func writeInterpretationBody(out io.Writer, interpretation domain.CompareInterpretation, names *domain.CurrentNames) {
	if interpretation.BaselineVariant != "" && interpretation.BaselineSource == "plan_research" {
		fmt.Fprintf(out, "Baseline %s comes from the plan research\n", names.VariantName(interpretation.BaselineVariant))
	}
	writeField(out, "", "Baseline arm", interpretation.BaselineArm)
	if len(interpretation.BaselineGroupValues) > 0 {
		writeField(out, "", "Baseline group", valuesLabel(interpretation.BaselineGroupValues))
	}
	writeField(out, "", "Residual axes", strings.Join(interpretation.ResidualAxes, ", "))
	writeCellBreakdowns(out, interpretation.CellBreakdowns, names)
	writePaired(out, interpretation.Paired, names)

	if len(interpretation.MissingMetrics) > 0 {
		fmt.Fprintln(out, "Missing or undefined metrics (null and missing are not 0):")
	}
	for _, missing := range interpretation.MissingMetrics {
		fmt.Fprintf(out, "  %s %s [%s]: %d finite, %d zero, %d null",
			variantLabel(names.VariantName(missing.VariantName), missing.Revision, missing.StepName, missing.ArmName, missing.GroupValues, missing.CohortID), missing.Metric, missing.Status,
			missing.FiniteCount, missing.ZeroCount, missing.NullCount)
		if missing.MissingCount > 0 {
			fmt.Fprintf(out, ", %d missing", missing.MissingCount)
		}
		fmt.Fprintln(out)
		if missing.Message != "" {
			fmt.Fprintf(out, "    %s\n", missing.Message)
		}
	}

	if len(interpretation.SideEffects) > 0 {
		fmt.Fprintln(out, "Side effects:")
	}
	for _, effect := range interpretation.SideEffects {
		fmt.Fprintf(out, "  %s %s: %s", variantLabel(names.VariantName(effect.VariantName), effect.Revision, effect.StepName, effect.ArmName, effect.GroupValues, effect.CohortID), effect.Metric, effect.Status)
		if effect.DeclaredSideEffect {
			fmt.Fprint(out, " (declared side effect)")
		}
		if effect.PairedMeanDelta != nil {
			fmt.Fprintf(out, ", paired delta %+.6g over %d cells", *effect.PairedMeanDelta, effect.PairedCellCount)
		}
		if effect.Message != "" {
			fmt.Fprintf(out, ": %s", effect.Message)
		}
		fmt.Fprintln(out)
		writeConditions(out, "    ", effect.RequiredCondition, effect.ConditionStatus, effect.ObservedConditions)
	}
}

// writeCellBreakdowns shows metrics where repeated runs share a cell, so observations are not read as seeds.
func writeCellBreakdowns(out io.Writer, breakdowns []domain.CompareMetricCellBreakdown, names *domain.CurrentNames) {
	header := false
	for _, breakdown := range breakdowns {
		if breakdown.ObservationCount <= breakdown.UniqueCellCount {
			continue
		}
		if !header {
			fmt.Fprintln(out, "Repeated cells (repeated runs of one cell are not extra seeds):")
			header = true
		}
		fmt.Fprintf(out, "  %s %s: %d distinct cells from %d observations, cell mean %.6g ± %.6g",
			variantLabel(names.VariantName(breakdown.VariantName), breakdown.Revision, breakdown.StepName, breakdown.ArmName, breakdown.GroupValues, breakdown.CohortID), breakdown.Metric,
			breakdown.UniqueCellCount, breakdown.ObservationCount, breakdown.CellMean, breakdown.CellStd)
		if breakdown.ZeroCellCount > 0 {
			fmt.Fprintf(out, ", %d zero cells", breakdown.ZeroCellCount)
		}
		fmt.Fprintln(out)
		for _, cell := range breakdown.Cells {
			if cell.Repeated {
				fmt.Fprintf(out, "    %s: %d observations, mean %.6g (min %.6g, max %.6g) [%s]\n",
					cell.CellKey, cell.ObservationCount, cell.Mean, cell.Min, cell.Max, strings.Join(cell.RunIDs, ", "))
			}
		}
	}
}

func writePaired(out io.Writer, comparisons []domain.PairedMetricComparison, names *domain.CurrentNames) {
	if len(comparisons) > 0 {
		fmt.Fprintln(out, "Paired differences (candidate minus baseline on shared cells):")
	}
	for _, paired := range comparisons {
		fmt.Fprintf(out, "  %s vs %s",
			candidateLabel(names.VariantName(paired.VariantName), paired.Revision, paired.ArmName, nil, paired.GroupValues),
			candidateLabel(names.VariantName(paired.BaselineVariant), paired.BaselineRevision, paired.BaselineArm, nil, paired.BaselineGroupValues))
		if paired.CohortID != "" {
			fmt.Fprintf(out, " {cohort %s}", paired.CohortID)
		}
		if paired.StepName != "" {
			fmt.Fprintf(out, " [%s]", paired.StepName)
		}
		if paired.CodeChanged != nil {
			fmt.Fprintf(out, " code_changed=%t", *paired.CodeChanged)
		}
		if len(paired.ChangedVars) > 0 {
			fmt.Fprintf(out, " changed_vars=%s", strings.Join(paired.ChangedVars, ","))
		}
		if paired.PairedCellCount == 0 {
			// The zero-valued statistics of an unmatched comparison are not a measured difference.
			fmt.Fprintf(out, " %s: no paired cells\n", paired.Metric)
		} else {
			fmt.Fprintf(out, " %s: %+.6g ± %.6g (%d cells, +%d/-%d/%dtie)\n",
				paired.Metric, paired.PairedMeanDelta, paired.PairedStdDelta, paired.PairedCellCount,
				paired.PositiveCount, paired.NegativeCount, paired.ZeroCount)
		}
		for _, cell := range paired.Cells {
			fmt.Fprintf(out, "    %s: %.6g - %.6g = %+.6g", cell.CellKey, cell.CandidateValue, cell.BaselineValue, cell.Delta)
			if cell.Repeated {
				fmt.Fprintf(out, " (observations: candidate %d, baseline %d)", cell.CandidateObservations, cell.BaselineObservations)
			}
			fmt.Fprintln(out)
		}
		writeField(out, "    ", "Unpaired candidate cells", strings.Join(paired.UnpairedCandidateCells, ", "))
		writeField(out, "    ", "Unpaired baseline cells", strings.Join(paired.UnpairedBaselineCells, ", "))
		if paired.SingleCellDriven {
			fmt.Fprint(out, "    SINGLE-CELL DRIVEN")
			if len(paired.DriverCells) > 0 {
				fmt.Fprintf(out, ": driver cells %s", strings.Join(paired.DriverCells, ", "))
			}
			fmt.Fprintln(out)
		}
		for _, omitted := range paired.LeaveOneOut {
			fmt.Fprintf(out, "    Without %s: mean delta %+.6g over %d cells (shift %+.6g)",
				omitted.OmittedCellKey, omitted.PairedMeanDelta, omitted.RemainingCellCount, omitted.DeltaShift)
			if omitted.SignFlipped {
				fmt.Fprint(out, ", sign flipped")
			}
			if omitted.EffectVanished {
				fmt.Fprint(out, ", effect vanished")
			}
			fmt.Fprintln(out)
		}
	}
}

func writeCompareLimitations(out io.Writer, indent string, limitations []domain.CompareLimitation, names *domain.CurrentNames) {
	for _, limitation := range limitations {
		fmt.Fprintf(out, "%s[%s] ", indent, limitation.Kind)
		if scope := limitationScope(limitation, names); scope != "" {
			fmt.Fprintf(out, "%s: ", scope)
		}
		fmt.Fprint(out, limitation.Message)
		if len(limitation.CellKeys) > 0 {
			fmt.Fprintf(out, " (cells %s)", strings.Join(limitation.CellKeys, ", "))
		}
		if len(limitation.RunIDs) > 0 {
			fmt.Fprintf(out, " [%s]", strings.Join(limitation.RunIDs, ", "))
		}
		fmt.Fprintln(out)
	}
}

// limitationScope names the arm, group, or cohort a limitation applies to and is empty for a plain variant.
func limitationScope(limitation domain.CompareLimitation, names *domain.CurrentNames) string {
	if limitation.ArmName == "" && len(limitation.GroupValues) == 0 && limitation.CohortID == "" {
		return ""
	}
	label := candidateLabel(names.VariantName(limitation.VariantName), 0, limitation.ArmName, nil, limitation.GroupValues)
	if limitation.CohortID != "" {
		label += " {cohort " + limitation.CohortID + "}"
	}
	return label
}
