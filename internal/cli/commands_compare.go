package cli

import (
	"context"
	"fmt"
	"slices"
	"strings"

	"github.com/spf13/cobra"
	"github.com/spf13/pflag"

	"github.com/ennes323/perilea/internal/domain"
	"github.com/ennes323/perilea/internal/transport"
)

func (c *hubCLI) compare() *cobra.Command {
	var req transport.CompareRequest
	var plans []string
	var groupBy, baselineValue string
	cmd := &cobra.Command{
		Use:   "compare <exp>",
		Short: "Compare variant results across runs",
		Args:  cobra.ExactArgs(1),
		RunE: c.hubAction(func(cmd *cobra.Command, client *transport.HubClient, args []string) (any, error) {
			req := req
			req.ExperimentName = args[0]
			var err error
			if req.GroupBy, req.BaselineValue, err = parseGroupFlags(cmd.Flags(), groupBy, baselineValue); err != nil {
				return nil, err
			}
			if len(plans) == 1 && strings.TrimSpace(plans[0]) == "" {
				return nil, invalidArg("--plan requires a nonempty plan ID")
			}
			if req.IncludeArchived {
				if err := client.RequireCapability(cmd.Context(), transport.CapabilityLedgerLifecycle); err != nil {
					return nil, err
				}
			}
			if len(plans) > 1 {
				return client.CompareBatch(cmd.Context(), transport.CompareBatchRequest{CompareRequest: req, PlanIDs: plans})
			}
			if len(plans) == 1 {
				req.PlanID = plans[0]
			}
			report, err := client.Compare(cmd.Context(), req)
			if err != nil {
				return nil, err
			}
			if err := requireGroupByEcho(req.GroupBy, report.GroupBy); err != nil {
				return nil, err
			}
			return report, nil
		}),
	}
	cmd.Flags().StringVar(&req.BaselineVariant, "baseline", "", "Baseline variant name")
	cmd.Flags().StringArrayVar(&plans, "plan", nil, "Compare runs from this plan (repeat for independent reports)")
	cmd.Flags().StringVar(&req.StepName, "step", "", "Run step name")
	cmd.Flags().BoolVar(&req.AllRevisions, "all-revisions", false, "Include older variant revisions")
	cmd.Flags().BoolVar(&req.IncludeArchived, "include-archived", false, "Include archived variants in an experiment-wide comparison (a plan comparison always includes them)")
	cmd.Flags().StringVar(&groupBy, "group-by", "", "Compare groups of these comma-separated matrix axes, e.g. lr,wd (requires --plan)")
	cmd.Flags().StringVar(&baselineValue, "baseline-value", "", `Baseline group value as a JSON object, e.g. '{"lr":0.001,"wd":0.01}' (requires --group-by)`)
	return cmd
}

// parseGroupFlags returns the normalized --group-by axes and the typed --baseline-value object.
// It returns nil for a flag that was not passed.
func parseGroupFlags(flags *pflag.FlagSet, groupBy, baselineValue string) ([]string, map[string]any, error) {
	if !flags.Changed("group-by") {
		if flags.Changed("baseline-value") {
			return nil, nil, invalidArg("--baseline-value requires --group-by")
		}
		return nil, nil, nil
	}
	axes, err := domain.NormalizeGroupBy(strings.Split(groupBy, ","))
	if err != nil {
		return nil, nil, invalidArg("invalid --group-by %q: %w", groupBy, err)
	}
	if !flags.Changed("baseline-value") {
		return axes, nil, nil
	}
	var baseline map[string]any
	if err := domain.UnmarshalJSONNumbers([]byte(baselineValue), &baseline); err != nil {
		return nil, nil, invalidArg("invalid --baseline-value, expected a JSON object: %w", err)
	}
	if len(baseline) == 0 {
		return nil, nil, invalidArg("invalid --baseline-value %q: expected a non-empty JSON object", baselineValue)
	}
	return axes, baseline, nil
}

// requireGroupByEcho fails when the Hub did not echo the requested group_by axes, as an older Hub
// ignores the unknown field and answers with merged averages instead of group rows.
func requireGroupByEcho(requested, echoed []string) error {
	if len(requested) == 0 {
		return nil
	}
	got := slices.Clone(echoed)
	slices.Sort(got)
	if !slices.Equal(requested, got) {
		return fmt.Errorf("%w: Hub did not apply requested group_by %v (it returned %v); the Hub may be older than this CLI and not support --group-by", domain.ErrPrecondition, requested, echoed)
	}
	return nil
}

func (c *hubCLI) diff() *cobra.Command {
	var experiment string
	cmd := &cobra.Command{
		Use:   "diff <refA> [<refB>]",
		Short: "Compare code and configuration between refs",
		Args:  cobra.RangeArgs(1, 2),
		RunE: c.action(func(ctx context.Context, client *transport.HubClient, args []string) (any, error) {
			req := transport.DiffRequest{ExperimentName: experiment, RefA: args[0]}
			if len(args) == 2 {
				req.RefB = args[1]
			}
			return client.Diff(ctx, req)
		}),
	}
	cmd.Flags().StringVar(&experiment, "exp", "", "Experiment name for variant refs")
	return cmd
}
