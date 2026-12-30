package cli

import (
	"context"
	"fmt"
	"io"
	"os"
	"os/signal"
	"regexp"
	"slices"
	"strings"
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
			return domain.ResolveStatus(domain.StatusSelector{Target: args[0]}, func(sel domain.StatusSelector) (domain.StatusSummary, error) {
				return client.GetStatus(ctx, transport.StatusRequest(sel))
			})
		}),
	}
	cmd.Flags().StringVar(&req.ExperimentName, "exp", "", "Experiment name")
	cmd.Flags().StringVar(&req.PlanID, "plan", "", "Plan ID")
	cmd.Flags().StringVar(&req.RunID, "run", "", "Run ID")
	return cmd
}

func (c *hubCLI) logs() *cobra.Command {
	var req transport.LogsTailRequest
	var follow, listFiles, raw bool
	var file string
	var pollInterval time.Duration
	cmd := &cobra.Command{
		Use:   "logs <run-id>",
		Short: "Read run logs or inspect files under out/ (non-evidence)",
		Args:  cobra.ExactArgs(1),
		RunE: c.hubAction(func(cmd *cobra.Command, client *transport.HubClient, args []string) (any, error) {
			flags := cmd.Flags()
			if listFiles {
				if flags.Changed("file") || follow || flags.Changed("grep") || flags.Changed("tail") || raw {
					return nil, fmt.Errorf("%w: --list-files cannot be combined with --file, --follow, --grep, --tail or --raw", domain.ErrInvalidArgument)
				}
				return client.ListRunOutputs(cmd.Context(), args[0])
			}
			if flags.Changed("file") {
				if follow || flags.Changed("grep") {
					return nil, fmt.Errorf("%w: --file cannot be combined with --follow or --grep", domain.ErrInvalidArgument)
				}
				query := transport.RunOutputTailRequest{Path: file}
				if flags.Changed("tail") {
					query.TailLines = req.TailLines
				}
				if err := query.Validate(); err != nil {
					return nil, err
				}
				result, err := client.TailRunOutput(cmd.Context(), args[0], query)
				if err != nil {
					return nil, err
				}
				if !raw {
					result.Content = transport.FoldCarriageReturns(result.Content)
				}
				if !c.jsonOutput {
					writeOutputNotice(cmd.ErrOrStderr(), result.Source, result.NonEvidence, result.Truncated)
				}
				return result, nil
			}
			if !follow {
				var filter *regexp.Regexp
				if req.Grep != "" {
					var err error
					filter, err = regexp.Compile(req.Grep)
					if err != nil {
						return nil, fmt.Errorf("%w: --grep: %v", domain.ErrInvalidArgument, err)
					}
				}
				result, err := client.GetRunLogs(cmd.Context(), args[0], req)
				if err == nil && !raw {
					result.Lines = foldLogLines(result.Lines, filter)
				}
				return result, err
			}
			if pollInterval <= 0 {
				return nil, invalidArg("--poll-interval must be positive")
			}
			ctx, stop := signal.NotifyContext(cmd.Context(), os.Interrupt, syscall.SIGTERM)
			defer stop()
			return nil, c.followLogs(ctx, cmd.OutOrStdout(), cmd.ErrOrStderr(), client, args[0], req, pollInterval, raw)
		}),
	}
	cmd.Flags().BoolVar(&listFiles, "list-files", false, "List files under out/ instead of reading the log")
	cmd.Flags().StringVar(&file, "file", "", "Read the tail of a relative path under out/ (default 20 lines, up to 64 KiB)")
	cmd.Flags().BoolVar(&raw, "raw", false, "Preserve carriage returns in the returned text")
	cmd.Flags().IntVar(&req.TailLines, "tail", defaultLogTailLines, "Maximum lines in the initial tail (default 20 with --file)")
	cmd.Flags().StringVar(&req.Grep, "grep", "", "Keep matching lines")
	cmd.Flags().BoolVarP(&follow, "follow", "f", false, "Follow new log lines until the run finishes")
	cmd.Flags().DurationVar(&pollInterval, "poll-interval", time.Second, "Maximum log polling interval with --follow")
	return cmd
}

// Keep the original page intact for the next poll's legacy overlap comparison.
func foldLogLines(lines []string, filter *regexp.Regexp) []string {
	folded := slices.Clone(lines)
	for i, line := range lines {
		folded[i] = transport.FoldCarriageReturnsMatching(line, filter)
	}
	return folded
}

type logReader interface {
	GetRun(ctx context.Context, runID string) (domain.Run, error)
	GetRunLogs(ctx context.Context, runID string, req transport.LogsTailRequest) (transport.LogsTailResponse, error)
}

func (c *hubCLI) followLogs(ctx context.Context, out, errOut io.Writer, client logReader, runID string, req transport.LogsTailRequest, interval time.Duration, raw bool) error {
	minimum := min(interval, 100*time.Millisecond)
	delay := minimum

	var filter *regexp.Regexp
	if req.Grep != "" {
		var err error
		filter, err = regexp.Compile(req.Grep)
		if err != nil {
			return fmt.Errorf("%w: --grep: %v", domain.ErrInvalidArgument, err)
		}
	}
	var fragment logFragment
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
		poll.AfterOffset = previous.TotalBytes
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
		}
		if legacy {
			poll.AfterOffset = 0
		}
		poll.TailLines = limit
		if !first && !legacy {
			// Ask for the Worker's cap so that a burst between two polls is not cut.
			poll.TailLines = max(limit, maxLogTailLines)
		}
		// Start raw: even a nonmatching first page can have a partial line.
		// Legacy Workers need server filtering for text-overlap detection.
		poll.Grep = ""
		if legacy {
			poll.Grep = req.Grep
		}
		current, lost, err := readFollowPage(ctx, client, runID, poll, filter, first, &fragment)
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			return err
		}
		legacy = legacy || len(current.Lines) > 0 && len(current.LineOffsets) != len(current.Lines)
		if legacy && filter != nil && poll.Grep == "" {
			current.Lines = slices.DeleteFunc(current.Lines, func(line string) bool { return !filter.MatchString(line) })
			current.LineOffsets = nil
		}
		if current.RunStatus != "" {
			status = current.RunStatus
		}
		if current.TotalBytes < previous.TotalBytes {
			fragment.reset()
		}
		start := 0
		if !first && current.TotalBytes >= previous.TotalBytes && len(current.LineOffsets) == len(current.Lines) {
			for i, offset := range current.LineOffsets {
				// A capped-page retry can return the whole pending line. Its
				// bytes were read before, but the line has not been emitted.
				if fragment.text.Len() > 0 && offset == fragment.offset {
					break
				}
				end := offset + int64(len(current.Lines[i]))
				if offset >= previous.TotalBytes || end > previous.TotalBytes {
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
		chunk := current
		chunk.Lines = current.Lines[start:]
		if len(current.LineOffsets) == len(current.Lines) {
			chunk.LineOffsets = current.LineOffsets[start:]
		}
		if !first && !legacy && filter == nil && current.TotalBytes >= previous.TotalBytes && len(chunk.Lines) > 0 {
			// A delivered partial line can leave a single newline.
			capped := len(current.Lines) >= maxLogTailLines || current.TotalBytes-poll.AfterOffset > maxLogTailScanBytes
			lost = chunk.LineOffsets[0] > poll.AfterOffset+1 || capped && chunk.LineOffsets[0] > poll.AfterOffset
		}
		if filter != nil && !legacy {
			fragment.filter(&chunk, filter, poll.AfterOffset, status.IsTerminal())
		}
		// --tail counts matches, not raw lines or the buffered prefix.
		if first && req.TailLines > 0 && len(chunk.Lines) > req.TailLines {
			skip := len(chunk.Lines) - req.TailLines
			chunk.Lines = chunk.Lines[skip:]
			if len(chunk.LineOffsets) > 0 {
				chunk.LineOffsets = chunk.LineOffsets[skip:]
			}
		}
		if lost {
			fmt.Fprintf(errOut, "Warning: lines may be missing from this follow output. After the run ends, read the full log with `perilea artifact fetch %s:output.log --out <file>`. A lost run has no collected log.\n", runID)
		}
		if len(chunk.Lines) > 0 {
			if !raw {
				chunk.Lines = foldLogLines(chunk.Lines, filter)
			}
			if err := c.printResult(out, chunk); err != nil {
				return err
			}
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

// readFollowPage retains the raw tail for fragment assembly. If a burst
// reaches the line cap, recover older matches from the same byte range.
// LogsTailResponse has no separate start field; LineOffsets[0] is the
// first returned byte of a nonempty raw page.
func readFollowPage(ctx context.Context, client logReader, runID string, poll transport.LogsTailRequest, filter *regexp.Regexp, first bool, fragment *logFragment) (transport.LogsTailResponse, bool, error) {
	raw, err := client.GetRunLogs(ctx, runID, poll)
	if err != nil || filter == nil || poll.Grep != "" {
		return raw, false, err
	}
	hasOffsets := len(raw.LineOffsets) == len(raw.Lines)
	limit := min(poll.TailLines, maxLogTailLines)
	if limit <= 0 {
		limit = maxLogTailLines
	}
	full := len(raw.Lines) >= limit
	if first {
		// No earlier matches can be missing when the initial page covers
		// the whole file, or all of its lines already match.
		if !full || hasOffsets && raw.LineOffsets[0] == 0 {
			return raw, false, nil
		}
		if !slices.ContainsFunc(raw.Lines, func(line string) bool { return !filter.MatchString(line) }) {
			return raw, false, nil
		}
	} else {
		if !hasOffsets || raw.TotalBytes < poll.AfterOffset || len(raw.LineOffsets) > 0 && raw.LineOffsets[0] < poll.AfterOffset {
			return raw, false, nil
		}
		if !full {
			gap := len(raw.LineOffsets) > 0 && raw.LineOffsets[0] > poll.AfterOffset
			lost := raw.TotalBytes-poll.AfterOffset > maxLogTailScanBytes || gap && !fragment.skippedTerminator(raw, poll.AfterOffset)
			return raw, lost, nil
		}
	}
	retry := poll
	retry.Grep = filter.String()
	matches, err := client.GetRunLogs(ctx, runID, retry)
	if err != nil {
		return raw, false, err
	}
	if fragment.text.Len() > 0 && hasOffsets && raw.LineOffsets[0] > poll.AfterOffset &&
		(len(matches.LineOffsets) == 0 || matches.LineOffsets[0] != poll.AfterOffset) {
		// The exact-range grep cannot test an anchored pattern across
		// the cut if the first suffix alone did not match. Recover that
		// line only on overflow, never by moving the polling cursor.
		retry.AfterOffset = fragment.offset
		matches, err = client.GetRunLogs(ctx, runID, retry)
		if err != nil {
			return raw, false, err
		}
	}
	if !hasOffsets {
		return matches, false, nil
	}
	if matches.TotalBytes < raw.TotalBytes || len(matches.LineOffsets) != len(matches.Lines) {
		return raw, true, nil
	}
	if matches.TotalBytes == raw.TotalBytes && matches.RunStatus.IsTerminal() {
		raw.RunStatus = matches.RunStatus
	}
	// A retry may observe newer bytes. Leave them for the next poll at
	// raw.TotalBytes and merge only the missing prefix.
	n := 0
	for n < len(matches.LineOffsets) && matches.LineOffsets[n] < raw.LineOffsets[0] {
		n++
	}
	if n > 0 {
		raw.Lines = slices.Concat(matches.Lines[:n], raw.Lines)
		raw.LineOffsets = slices.Concat(matches.LineOffsets[:n], raw.LineOffsets)
	}
	lost := !first && (len(matches.Lines) >= maxLogTailLines || matches.TotalBytes-retry.AfterOffset > maxLogTailScanBytes)
	return raw, lost, nil
}

type logFragment struct {
	offset int64
	text   strings.Builder
}

func (f *logFragment) reset() { f.text.Reset() }

// The Worker and Hub skip an LF at the requested byte if it terminates
// the preceding fragment. On a capped page a gap can instead mean loss.
func (f *logFragment) skippedTerminator(page transport.LogsTailResponse, requested int64) bool {
	if f.text.Len() == 0 || len(page.Lines) >= maxLogTailLines || page.TotalBytes-requested > maxLogTailScanBytes {
		return false
	}
	if len(page.LineOffsets) == 0 {
		return page.TotalBytes == requested+1
	}
	return page.LineOffsets[0] == requested+1
}

func (f *logFragment) filter(chunk *transport.LogsTailResponse, filter *regexp.Regexp, requested int64, terminal bool) {
	terminated := f.skippedTerminator(*chunk, requested)
	lines, offsets := chunk.Lines, chunk.LineOffsets
	chunk.Lines, chunk.LineOffsets = nil, nil
	emit := func(offset int64, line string) {
		if filter.MatchString(line) {
			chunk.Lines = append(chunk.Lines, line)
			chunk.LineOffsets = append(chunk.LineOffsets, offset)
		}
	}
	if terminated {
		emit(f.offset, f.text.String())
		f.reset()
	} else if len(offsets) > 0 && offsets[0] != requested {
		// Replacement, repeated full line, or gap. Never join unrelated bytes.
		f.reset()
	}
	for i, line := range lines {
		offset := offsets[i]
		partial := i == len(lines)-1 && offset+int64(len(line)) >= chunk.TotalBytes
		if f.text.Len() > 0 || partial {
			if f.text.Len() == 0 {
				f.offset = offset
			}
			f.text.WriteString(line)
			if partial {
				continue
			}
			line, offset = f.text.String(), f.offset
			f.reset()
		}
		// Keep CR in a fragment until LF arrives. Only then trim the
		// CRLF terminator. A peer that strips a final bare CR before
		// transport makes that byte indistinguishable from a newline.
		emit(offset, strings.TrimSuffix(line, "\r"))
	}
	if terminal && f.text.Len() > 0 {
		emit(f.offset, f.text.String())
		f.reset()
	}
}
