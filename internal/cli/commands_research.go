package cli

import (
	"context"
	"fmt"
	"strings"

	"github.com/spf13/cobra"

	"github.com/ennes323/perilea/internal/domain"
	"github.com/ennes323/perilea/internal/transport"
)

func (c *hubCLI) conclude() *cobra.Command {
	var note, conclusion, supersedesID string
	var judgment transport.ConcludeRequest
	var query domain.CompareQuery
	var groupBy, baselineValue string
	var pins, more []string
	cmd := &cobra.Command{
		Use:   "conclude <exp>[/<var>]",
		Short: "Record a judgment and update an experiment or variant note and conclusion",
		Args:  cobra.ExactArgs(1),
		RunE: c.hubAction(func(cmd *cobra.Command, client *transport.HubClient, args []string) (any, error) {
			req := judgment
			req.ExperimentName = args[0]
			if strings.Contains(args[0], "/") {
				exp, variant, err := splitVariant(args[0])
				if err != nil {
					return nil, err
				}
				req.ExperimentName, req.VariantName = exp, variant
			}
			flags := cmd.Flags()
			if flags.Changed("supersedes-judgment-id") {
				if flags.Changed("supersedes") && req.SupersedesJudgmentID != supersedesID {
					return nil, fmt.Errorf("%w: conflicting --supersedes and --supersedes-judgment-id; use one spelling", domain.ErrInvalidArgument)
				}
				req.SupersedesJudgmentID = supersedesID
			}
			if flags.Changed("note") {
				req.Note = &note
			}
			if flags.Changed("conclusion") {
				req.Conclusion = &conclusion
			}
			if req.Transition != "" && !req.Transition.Valid() {
				return nil, invalidArg("invalid --transition %q (expected initial, maintained, revised, or superseded)", req.Transition)
			}
			groupAxes, baseline, err := parseGroupFlags(flags, groupBy, baselineValue)
			if err != nil {
				return nil, err
			}
			req.PlanID = query.PlanID
			if req.EvidenceID == "" {
				for _, name := range []string{"baseline", "step", "all-revisions", "include-archived", "group-by", "baseline-value"} {
					if flags.Changed(name) {
						return nil, invalidArg("--%s requires --evidence-id", name)
					}
				}
			} else {
				compare := query
				compare.Experiment = req.ExperimentName
				compare.GroupBy, compare.BaselineValue = groupAxes, baseline
				req.CompareQuery = &compare
			}
			if req.Note == nil && req.Conclusion == nil && req.Decision == "" && req.Rationale == "" &&
				len(req.Limitations) == 0 && len(req.NextQuestions) == 0 && req.EvidenceID == "" &&
				req.SupersedesJudgmentID == "" && req.Transition == "" && req.TransitionReason == "" {
				return nil, invalidArg("provide --note or --conclusion, or a judgment flag (--decision, --rationale, --limitation, --next-question, --evidence-id, --supersedes, --transition, --transition-reason)")
			}
			for _, raw := range more {
				var ref transport.EvidenceRef
				if err := domain.UnmarshalJSONNumbers([]byte(raw), &ref); err != nil {
					return nil, invalidArg("--more-evidence requires a JSON object with compare_query (or query) and evidence_id")
				}
				q, err := ref.ResolveQuery()
				if err != nil {
					return nil, err
				}
				if q == nil || ref.EvidenceID == "" {
					return nil, invalidArg("--more-evidence requires a JSON object with compare_query (or query) and evidence_id")
				}
				if len(q.GroupBy) == 0 && len(q.BaselineValue) > 0 {
					return nil, fmt.Errorf("%w: --more-evidence baseline_value requires group_by", domain.ErrInvalidArgument)
				}
				if len(q.GroupBy) > 0 {
					axes, err := domain.NormalizeGroupBy(q.GroupBy)
					if err != nil {
						return nil, fmt.Errorf("%w: invalid --more-evidence group_by: %v", domain.ErrInvalidArgument, err)
					}
					q.GroupBy = axes
					domain.NormalizeVars(q.BaselineValue)
				}
				req.MoreEvidence = append(req.MoreEvidence, ref)
			}
			for _, pin := range pins {
				runID, name, err := splitArtifact(pin)
				if err != nil {
					return nil, err
				}
				req.PinArtifacts = append(req.PinArtifacts, domain.ArtifactRef{RunID: runID, Name: name})
			}
			return transport.ConcludeWithEvidenceCheck(cmd.Context(), client, req, requireGroupByEcho)
		}),
	}
	flags := cmd.Flags()
	flags.StringVar(&note, "note", "", "Set the note")
	flags.StringVar(&conclusion, "conclusion", "", "Set the conclusion")
	flags.StringVar(&judgment.Decision, "decision", "", "Decision made by this judgment")
	flags.StringArrayVar(&more, "more-evidence", nil, `Bind another comparison as {"compare_query":{"plan_id":"..."},"evidence_id":"..."} (repeat up to seven times with --evidence-id)`)
	flags.StringArrayVar(&pins, "pin-artifact", nil, "Pin an adopted artifact as <run>:<name> with this judgment, repeatable")
	flags.StringVar(&judgment.Rationale, "rationale", "", "Reason for the decision")
	flags.StringArrayVar(&judgment.Limitations, "limitation", nil, "Limitation of the judgment, repeatable")
	flags.StringArrayVar(&judgment.NextQuestions, "next-question", nil, "Open question to check next, repeatable")
	flags.StringVar(&judgment.EvidenceID, "evidence-id", "", "Evidence ID from compare to bind to the judgment")
	flags.StringVar(&judgment.SupersedesJudgmentID, "supersedes", "", "ID of the earlier judgment that this one follows")
	flags.StringVar(&supersedesID, "supersedes-judgment-id", "", "Alias of --supersedes")
	flags.StringVar((*string)(&judgment.Transition), "transition", "", "Relation to the earlier judgment (initial, maintained, revised, superseded)")
	flags.StringVar(&judgment.TransitionReason, "transition-reason", "", "Reason for the transition")
	flags.StringVar(&query.PlanID, "plan", "", "Plan ID linked to the judgment and, with --evidence-id, of the compared evidence")
	flags.StringVar(&query.BaselineVariant, "baseline", "", "Baseline variant of the compared evidence")
	flags.StringVar(&query.StepName, "step", "", "Run step name of the compared evidence")
	flags.BoolVar(&query.AllRevisions, "all-revisions", false, "The compared evidence included older variant revisions")
	flags.BoolVar(&query.IncludeArchived, "include-archived", false, "The experiment-wide evidence included archived variants (a plan comparison always includes them)")
	flags.StringVar(&groupBy, "group-by", "", "Comma-separated matrix axes of the compared evidence, e.g. lr,wd")
	flags.StringVar(&baselineValue, "baseline-value", "", `Baseline group value of the compared evidence as a JSON object, e.g. '{"lr":0.001,"wd":0.01}'`)
	flags.StringVar(&judgment.ClientRequestID, "client-request-id", "", "Ledger-wide unique judgment ID, e.g. <exp>-<var>-<id> (reuse only for retries)")
	return cmd
}

func (c *hubCLI) brief() *cobra.Command {
	var variant, judgmentID string
	var full bool
	cmd := &cobra.Command{
		Use:   "brief <exp>",
		Short: "Show the research handover brief for an experiment or variant",
		Args:  cobra.ExactArgs(1),
		RunE: c.action(func(ctx context.Context, client *transport.HubClient, args []string) (any, error) {
			req := transport.BriefRequest{ExperimentName: args[0], VariantName: variant, Detail: "summary", JudgmentID: judgmentID}
			if full {
				req.Detail = "full"
			}
			report, err := client.Brief(ctx, req)
			if err == nil && judgmentID != "" && (len(report.History) != 1 || report.History[0].Record.ID != judgmentID || report.LatestJudgment != nil) {
				return nil, fmt.Errorf("%w: Hub did not select judgment_id %q; upgrade the Hub", domain.ErrPrecondition, judgmentID)
			}
			return report, err
		}),
	}
	cmd.Flags().BoolVar(&full, "full", false, "Return full judgment details instead of a summary")
	cmd.Flags().StringVar(&judgmentID, "judgment", "", "Return only this judgment in full detail")
	cmd.Flags().StringVar(&variant, "variant", "", "Limit the brief to one variant")
	return cmd
}
