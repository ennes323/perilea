package cli

import (
	"encoding/json"
	"fmt"
	"io"
	"strings"

	"github.com/ennes323/perilea/internal/domain"
)

// writeInitialName shows the initial name of a renamed target.
func writeInitialName(out io.Writer, initial, current string) {
	if current != "" {
		writeField(out, "", "initial_name", initial)
	}
}

// hasArms reports whether a plan declares Named Arms. Its research baseline then names an arm.
func hasArms(plan domain.Plan) bool {
	var spec struct {
		Arms []json.RawMessage `json:"arms"`
	}
	return json.Unmarshal(plan.Spec, &spec) == nil && len(spec.Arms) > 0
}

// isScratchPlan reports whether a plan is an isolated scratch DAG rehearsal.
func isScratchPlan(plan domain.Plan) bool {
	var spec struct {
		Scratch bool `json:"hub_scratch"`
	}
	return json.Unmarshal(plan.Spec, &spec) == nil && spec.Scratch
}

func writeSource(out io.Writer, worktree, commit string, dirty *bool) {
	if worktree != "" {
		fmt.Fprintf(out, "source_worktree: %s\n", worktree)
	}
	if commit != "" {
		fmt.Fprintf(out, "source_commit: %s\n", commit)
	}
	if dirty != nil {
		fmt.Fprintf(out, "dirty: %t\n", *dirty)
	}
}

// compactJSON renders a decoded JSON value with sorted object keys.
func compactJSON(value any) string {
	data, err := json.Marshal(value)
	if err != nil {
		return fmt.Sprint(value)
	}
	return string(data)
}

// writeField prints a labeled value and omits empty values.
func writeField(out io.Writer, indent, label, value string) {
	if value != "" {
		fmt.Fprintf(out, "%s%s: %s\n", indent, label, value)
	}
}

func writeList(out io.Writer, label string, values []string) {
	if len(values) == 0 {
		return
	}
	fmt.Fprintf(out, "  %s:\n", label)
	for _, value := range values {
		fmt.Fprintf(out, "    - %s\n", value)
	}
}

func listOrNone(values []string) string {
	if len(values) == 0 {
		return "none"
	}
	return strings.Join(values, ", ")
}
