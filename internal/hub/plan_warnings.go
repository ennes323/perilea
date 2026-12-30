package hub

import (
	"fmt"
	"maps"
	"slices"
	"strings"

	"github.com/ennes323/perilea/internal/domain"
	"github.com/ennes323/perilea/internal/syncer"
)

func planSpecWarnings(spec domain.PlanSpec) []string {
	used := make(map[string]bool)
	var warnings []string
	for _, step := range spec.Steps {
		if len(step.ResultFiles) > 0 && !slices.ContainsFunc(syncer.DefaultResultFiles, func(name string) bool {
			return slices.Contains(step.ResultFiles, name)
		}) {
			warnings = append(warnings, fmt.Sprintf("step %q overrides default result_files (%s). Include them explicitly if needed",
				step.Name, strings.Join(syncer.DefaultResultFiles, ", ")))
		}
		if step.EffectiveScope() != domain.PlanSlotScopeMatrix {
			continue
		}
		args := slices.Clone(step.Command)
		for _, arm := range spec.Arms {
			args = append(args, arm.ExtraArgs[step.Name]...)
		}
		for _, key := range domain.ExtractCommandPlaceholders(args) {
			used[key] = true
		}
	}
	// All arms share the same matrix coordinates and step commands.
	seen := make(map[string]string)
	for _, arm := range spec.Arms {
		key, err := arm.ExecutionKey()
		if err != nil {
			continue
		}
		if first, ok := seen[key]; ok {
			warnings = append(warnings, fmt.Sprintf("arms %q and %q share execution inputs and will not be independent observations", first, arm.Name))
		} else {
			seen[key] = arm.Name
		}
	}
	for _, axis := range slices.Sorted(maps.Keys(spec.Matrix)) {
		if used[axis] {
			continue
		}
		n := len(spec.Matrix[axis])
		unit := "values"
		if n == 1 {
			unit = "value"
		}
		warnings = append(warnings, fmt.Sprintf("matrix axis %q (%d %s) is not referenced in any matrix step command via {%s}. Command arguments will not vary across this axis. Passing an argument alone does not confirm the program applies it.", axis, n, unit, axis))
	}
	if spec.Research != nil && spec.Research.Baseline != "" {
		for _, c := range spec.Research.AcceptanceCriteria {
			if !c.AgainstBaseline && c.Threshold == 0 &&
				(c.Comparator == domain.MetricComparatorGT || c.Comparator == domain.MetricComparatorLT) {
				warnings = append(warnings, fmt.Sprintf("acceptance criterion on %q compares absolute value (%s 0) while baseline %q is set. Set against_baseline: true to compare delta against the baseline.", c.Metric, c.Comparator, spec.Research.Baseline))
			}
		}
	}
	return warnings
}
