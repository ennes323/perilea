package cli

import (
	"fmt"
	"math"
	"strconv"
	"strings"
	"time"

	"github.com/spf13/cobra"

	"github.com/ennes323/perilea/internal/domain"
	"github.com/ennes323/perilea/internal/transport"
)

func (c *hubCLI) gc() *cobra.Command {
	var req transport.GCRequest
	var olderThan string
	cmd := &cobra.Command{
		Use:   "gc",
		Short: "Collect obsolete run artifacts and smoke refs",
		Args:  cobra.NoArgs,
		RunE: c.hubAction(func(cmd *cobra.Command, client *transport.HubClient, _ []string) (any, error) {
			req := req
			if req.RunOutputs && req.Smoke {
				return nil, fmt.Errorf("%w: --run-outputs cannot be combined with --smoke", domain.ErrInvalidArgument)
			}
			if cmd.Flags().Changed("older-than") {
				age, err := parseGCAge(olderThan)
				if err != nil {
					return nil, fmt.Errorf("invalid --older-than %q: %w", olderThan, err)
				}
				req.OlderThanSeconds = int64(age / time.Second)
				if age%time.Second != 0 {
					req.OlderThanSeconds++
				}
			}
			report, err := client.RunGC(cmd.Context(), req)
			if err != nil {
				return nil, err
			}
			if report.FailedCount > 0 {
				return c.partialFailure(cmd, report)
			}
			return report, nil
		}),
	}
	cmd.Flags().StringVar(&req.ExperimentName, "exp", "", "Limit collection to an experiment")
	cmd.Flags().StringVar(&olderThan, "older-than", "", "Minimum age, for example 30d or 12h")
	cmd.Flags().BoolVar(&req.Superseded, "superseded", false, "Include superseded runs")
	cmd.Flags().BoolVar(&req.Smoke, "smoke", false, "Include smoke runs")
	cmd.Flags().BoolVar(&req.RunOutputs, "run-outputs", false, "Remove only unregistered out/ and work/ files of failed or cancelled formal runs")
	cmd.Flags().BoolVar(&req.DryRun, "dry-run", false, "Preview collection")
	return cmd
}

func parseGCAge(raw string) (time.Duration, error) {
	if days, ok := strings.CutSuffix(raw, "d"); ok {
		const day = 24 * time.Hour
		count, err := strconv.ParseUint(days, 10, 64)
		if err != nil || count == 0 || count > uint64(math.MaxInt64/day) {
			return 0, invalidArg("expected a positive whole number of days within range")
		}
		return time.Duration(count) * day, nil
	}
	age, err := time.ParseDuration(raw)
	if err != nil {
		return 0, invalidArg("%w", err)
	}
	if age <= 0 {
		return 0, invalidArg("duration must be positive")
	}
	return age, nil
}
