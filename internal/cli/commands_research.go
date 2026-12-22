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
	var note, conclusion string
	var judgment transport.ConcludeRequest
	var query domain.CompareQuery
	var groupBy, baselineValue string
	var pins []string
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
			if flags.Changed("note") {
				req.Note = &note
			}
			if flags.Changed("conclusion") {
				req.Conclusion = &conclusion
			}
			if req.Transition != "" && !req.Transition.Valid() {
				return nil, fmt.Errorf("invalid --transition %q (expected initial, maintained, revised, or superseded)", req.Transition)
			}
			groupAxes, baseline, err := parseGroupFlags(flags, groupBy, baselineValue)
			if err != nil {
				return nil, err
			}
			req.PlanID = query.PlanID
			if req.EvidenceID == "" {
				for _, name := range []string{"baseline", "step", "all-revisions", "include-archived", "group-by", "baseline-value"} {
					if flags.Changed(name) {
						return nil, fmt.Errorf("--%s requires --evidence-id", name)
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
				return nil, fmt.Errorf("provide --note or --conclusion, or a judgment flag (--decision, --rationale, --limitation, --next-question, --evidence-id, --supersedes, --transition, --transition-reason)")
			}
			if query.IncludeArchived {
				if err := client.RequireCapability(cmd.Context(), transport.CapabilityLedgerLifecycle); err != nil {
					return nil, err
				}
			}
			for _, pin := range pins {
				runID, name, err := splitArtifact(pin)
				if err != nil {
					return nil, err
				}
				req.PinArtifacts = append(req.PinArtifacts, domain.ArtifactRef{RunID: runID, Name: name})
			}
			if len(req.PinArtifacts) > 0 {
				if err := client.RequireCapability(cmd.Context(), transport.CapabilityArtifactProtection); err != nil {
					return nil, err
				}
			}
			return transport.ConcludeWithEvidenceCheck(cmd.Context(), client, req, requireGroupByEcho)
		}),
	}
	flags := cmd.Flags()
	flags.StringVar(&note, "note", "", "Set the note")
	flags.StringVar(&conclusion, "conclusion", "", "Set the conclusion")
	flags.StringVar(&judgment.Decision, "decision", "", "Decision made by this judgment")
	flags.StringArrayVar(&pins, "pin-artifact", nil, "Pin an adopted artifact as <run>:<name> with this judgment, repeatable")
	flags.StringVar(&judgment.Rationale, "rationale", "", "Reason for the decision")
	flags.StringArrayVar(&judgment.Limitations, "limitation", nil, "Limitation of the judgment, repeatable")
	flags.StringArrayVar(&judgment.NextQuestions, "next-question", nil, "Open question to check next, repeatable")
	flags.StringVar(&judgment.EvidenceID, "evidence-id", "", "Evidence ID from compare to bind to the judgment")
	flags.StringVar(&judgment.SupersedesJudgmentID, "supersedes", "", "ID of the earlier judgment that this one follows")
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
	var variant string
	cmd := &cobra.Command{
		Use:   "brief <exp>",
		Short: "Show the research handover brief for an experiment or variant",
		Args:  cobra.ExactArgs(1),
		RunE: c.action(func(ctx context.Context, client *transport.HubClient, args []string) (any, error) {
			return client.Brief(ctx, transport.BriefRequest{ExperimentName: args[0], VariantName: variant})
		}),
	}
	cmd.Flags().StringVar(&variant, "variant", "", "Limit the brief to one variant")
	return cmd
}
