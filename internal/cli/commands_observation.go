package cli

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/signal"
	"slices"
	"syscall"
	"time"

	"github.com/spf13/cobra"

	"github.com/ennes323/perilea/internal/domain"
	"github.com/ennes323/perilea/internal/transport"
)

const (
	defaultLogTailLines = 100
	// The Worker returns at most this many lines and scans at most this many bytes for one tail.
	maxLogTailLines     = 10_000
	maxLogTailScanBytes = 16 << 20
)

func (c *hubCLI) status() *cobra.Command {
	var req transport.StatusRequest
	cmd := &cobra.Command{
		Use:   "status [<exp>|<plan>|<run>]",
		Short: "Show Hub, experiment, plan, or run status",
		Args:  cobra.MaximumNArgs(1),
		RunE: c.hubAction(func(cmd *cobra.Command, client *transport.HubClient, args []string) (any, error) {
			ctx := cmd.Context()
			if len(args) == 0 {
				return client.GetStatus(ctx, req)
			}
			if cmd.Flags().Changed("exp") || cmd.Flags().Changed("plan") || cmd.Flags().Changed("run") {
				return nil, fmt.Errorf("%w: status target cannot be combined with --exp, --plan or --run", domain.ErrInvalidArgument)
			}
			summary, err := client.GetStatus(ctx, transport.StatusRequest{Target: args[0]})
			if err != nil || summary.Scope != "global" {
				return summary, err
			}
			// Legacy Hub daemons ignore Target and return the global summary.
			for _, probe := range []transport.StatusRequest{
				{RunID: args[0]},
				{PlanID: args[0]},
				{ExperimentName: args[0]},
			} {
				summary, err = client.GetStatus(ctx, probe)
				if err == nil || !errors.Is(err, domain.ErrNotFound) {
					return summary, err
				}
			}
			return summary, err
		}),
	}
	cmd.Flags().StringVar(&req.ExperimentName, "exp", "", "Experiment name")
	cmd.Flags().StringVar(&req.PlanID, "plan", "", "Plan ID")
	cmd.Flags().StringVar(&req.RunID, "run", "", "Run ID")
	return cmd
}

func (c *hubCLI) logs() *cobra.Command {
	var req transport.LogsTailRequest
	var follow bool
	var pollInterval time.Duration
	cmd := &cobra.Command{
		Use:   "logs <run-id>",
		Short: "Read run logs",
		Args:  cobra.ExactArgs(1),
		RunE: c.hubAction(func(cmd *cobra.Command, client *transport.HubClient, args []string) (any, error) {
			if !follow {
				return client.GetRunLogs(cmd.Context(), args[0], req)
			}
			if pollInterval <= 0 {
				return nil, fmt.Errorf("--poll-interval must be positive")
			}
			ctx, stop := signal.NotifyContext(cmd.Context(), os.Interrupt, syscall.SIGTERM)
			defer stop()
			return nil, c.followLogs(ctx, cmd.OutOrStdout(), cmd.ErrOrStderr(), client, args[0], req, pollInterval)
		}),
	}
	cmd.Flags().IntVar(&req.TailLines, "tail", defaultLogTailLines, "Maximum number of lines in the initial tail")
	cmd.Flags().StringVar(&req.Grep, "grep", "", "Keep matching lines")
	cmd.Flags().BoolVarP(&follow, "follow", "f", false, "Follow new log lines until the run finishes")
	cmd.Flags().DurationVar(&pollInterval, "poll-interval", time.Second, "Maximum log polling interval with --follow")
	return cmd
}

type logReader interface {
	GetRun(ctx context.Context, runID string) (domain.Run, error)
	GetRunLogs(ctx context.Context, runID string, req transport.LogsTailRequest) (transport.LogsTailResponse, error)
}

func (c *hubCLI) followLogs(ctx context.Context, out, errOut io.Writer, client logReader, runID string, req transport.LogsTailRequest, interval time.Duration) error {
	minimum := min(interval, 100*time.Millisecond)
	delay := minimum

	poll := req
	if req.TailLines > 0 {
		// Retain enough context to follow a sliding window even with a short initial tail.
		poll.TailLines = max(req.TailLines, defaultLogTailLines)
	}
	limit := poll.TailLines
	// Older Workers may ignore after_offset, so they keep the initial limit.
	legacy := false
	var previous transport.LogsTailResponse
	for first := true; ; first = false {
		var status domain.RunStatus
		if previous.RunStatus == "" {
			// Read status first so a legacy Hub's terminal poll includes the final logs.
			run, err := client.GetRun(ctx, runID)
			if err != nil {
				if ctx.Err() != nil {
					return nil
				}
				return err
			}
			status = run.Status
			poll.AfterOffset = 0
		} else {
			poll.AfterOffset = previous.TotalBytes
		}
		poll.TailLines = limit
		if !first && !legacy {
			// Ask for the Worker's cap so that a burst between two polls is not cut.
			poll.TailLines = max(limit, maxLogTailLines)
		}
		current, err := client.GetRunLogs(ctx, runID, poll)
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			return err
		}
		legacy = legacy || len(current.Lines) > 0 && len(current.LineOffsets) != len(current.Lines)
		start := 0
		if first && req.TailLines > 0 {
			start = max(0, len(current.Lines)-req.TailLines)
		} else if !first && current.TotalBytes >= previous.TotalBytes && len(current.LineOffsets) == len(current.Lines) {
			for i, offset := range current.LineOffsets {
				if offset >= previous.TotalBytes || offset+int64(len(current.Lines[i])) > previous.TotalBytes {
					break
				}
				start++
			}
		} else if len(current.LineOffsets) != len(current.Lines) && current.TotalBytes >= previous.TotalBytes {
			// Older Workers have no line offsets. The tail may slide while the run writes to the log.
			for overlap := min(len(previous.Lines), len(current.Lines)); overlap > 0; overlap-- {
				if slices.Equal(previous.Lines[len(previous.Lines)-overlap:], current.Lines[:overlap]) {
					start = overlap
					break
				}
			}
		}
		if !first && !legacy && current.TotalBytes >= previous.TotalBytes {
			capped := len(current.Lines) >= maxLogTailLines || current.TotalBytes-previous.TotalBytes > maxLogTailScanBytes
			var lost bool
			if req.Grep == "" {
				// One skipped byte is the newline of a delivered partial line, unless a limit cut the tail there.
				lost = start < len(current.Lines) && (current.LineOffsets[start] > previous.TotalBytes+1 ||
					capped && current.LineOffsets[start] > previous.TotalBytes)
			} else {
				// Matching lines have gaps between them, so only the limits can tell.
				// A tail that repeats a delivered line reaches back far enough.
				lost = capped && start == 0
			}
			if lost {
				fmt.Fprintf(errOut, "Warning: lines may be missing from this follow output. After the run ends, read the full log with `perilea artifact fetch %s:output.log --out <file>`. A lost run has no collected log.\n", runID)
			}
		}
		chunk := current
		chunk.Lines = current.Lines[start:]
		if len(current.LineOffsets) == len(current.Lines) {
			chunk.LineOffsets = current.LineOffsets[start:]
		}
		if len(chunk.Lines) > 0 {
			if err := c.printResult(out, chunk); err != nil {
				return err
			}
		}
		if current.RunStatus != "" {
			status = current.RunStatus
		}
		if status.IsTerminal() {
			return nil
		}
		if first || current.TotalBytes != previous.TotalBytes || len(chunk.Lines) > 0 {
			delay = minimum
		} else {
			delay = min(delay*2, interval)
		}
		select {
		case <-ctx.Done():
			return nil
		case <-time.After(delay):
		}
		previous = current
	}
}
