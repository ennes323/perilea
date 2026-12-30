package hub

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"os"
	"slices"
	"strings"

	"github.com/ennes323/perilea/internal/compare"
	"github.com/ennes323/perilea/internal/domain"
	"github.com/ennes323/perilea/internal/store"
	"github.com/ennes323/perilea/internal/transport"
)

type conclusionComparison struct {
	ref     transport.EvidenceRef
	request transport.CompareRequest
}

// Prepare the ordered targets without loading mutable ledger state. A single
// comparison retains the legacy experiment/variant-only replay identity.
func conclusionComparisons(req transport.ConcludeRequest, planID string) ([]conclusionComparison, string, error) {
	if len(req.MoreEvidence) >= domain.MaxConclusionEvidence || len(req.MoreEvidence) > 0 && strings.TrimSpace(req.EvidenceID) == "" {
		return nil, "", fmt.Errorf("%w: more_evidence requires a primary evidence_id and at most 8 total evidences", domain.ErrInvalidArgument)
	}
	refs := append([]transport.EvidenceRef{{CompareQuery: req.CompareQuery, EvidenceID: req.EvidenceID}}, req.MoreEvidence...)
	bindings := make([]conclusionComparison, len(refs))
	evidenceIDs := make([]string, len(refs))
	seen := make(map[string]bool)
	for i := range refs {
		ref := refs[i]
		if i > 0 {
			if _, err := ref.ResolveQuery(); err != nil {
				return nil, "", err
			}
			refs[i] = ref
		}
		if i > 0 && (ref.CompareQuery == nil || strings.TrimSpace(ref.EvidenceID) == "" || seen[ref.EvidenceID]) {
			return nil, "", fmt.Errorf("%w: more_evidence requires compare_query and distinct evidence_id values", domain.ErrInvalidArgument)
		}
		seen[ref.EvidenceID] = true
		evidenceIDs[i] = ref.EvidenceID
		cr := transport.CompareRequest{ExperimentName: req.ExperimentName}
		if q := ref.CompareQuery; q != nil {
			if q.BaselineVariant != "" && q.BaselineArm != "" && q.BaselineVariant != q.BaselineArm {
				return nil, "", fmt.Errorf("%w: compare_query baseline_variant %q and baseline_arm %q differ", domain.ErrInvalidArgument, q.BaselineVariant, q.BaselineArm)
			}
			cr.PlanID, cr.BaselineVariant, cr.StepName = q.PlanID, cmp.Or(q.BaselineVariant, q.BaselineArm), q.StepName
			cr.AllRevisions, cr.GroupBy, cr.BaselineValue, cr.IncludeArchived = q.AllRevisions, q.GroupBy, q.BaselineValue, q.IncludeArchived
		}
		if strings.HasPrefix(ref.EvidenceID, evidenceV1Prefix) && (len(cr.GroupBy) > 0 || len(cr.BaselineValue) > 0) {
			return nil, "", fmt.Errorf("%w: cmp:v1 evidence_id cannot bind a group_by or baseline_value comparison", domain.ErrInvalidArgument)
		}
		bindings[i] = conclusionComparison{ref, cr}
	}
	var digest string
	if req.ClientRequestID != "" && len(req.MoreEvidence) > 0 {
		var err error
		digest, err = domain.CanonicalDigest([]any{planID, evidenceIDs})
		if err != nil {
			return nil, "", fmt.Errorf("%w: invalid evidence query: %v", domain.ErrInvalidArgument, err)
		}
	}

	return bindings, digest, nil
}

// freezeSecondaryVerification strips raw observed_config maps from secondary cmp:v1
// design verification snapshots, matching cmp:v2 normalization and avoiding 8 MiB bloat.
func freezeSecondaryVerification(v *domain.PlanDesignVerification) *domain.PlanDesignVerification {
	if v == nil {
		return nil
	}
	out := *v
	out.Observations = slices.Clone(v.Observations)
	for i := range out.Observations {
		out.Observations[i].ObservedConfig = nil
	}
	return &out
}

func (h *Hub) Conclude(ctx context.Context, req transport.ConcludeRequest) (transport.ConcludeResponse, error) {
	var result transport.ConcludeResponse
	hasJudgment := req.Decision != "" || req.Rationale != "" || len(req.Limitations) > 0 || len(req.NextQuestions) > 0 || req.EvidenceID != "" ||
		req.PlanID != "" || req.SupersedesJudgmentID != "" || req.Transition != "" || req.TransitionReason != ""
	if req.ExperimentName == "" || (req.Note == nil && req.Conclusion == nil && !hasJudgment) {
		return result, fmt.Errorf("%w: an experiment and a note, conclusion, or judgment field are required", domain.ErrInvalidArgument)
	}
	if len(req.PinArtifacts) > 0 {
		if !hasJudgment && (req.Conclusion == nil || *req.Conclusion == "") {
			return result, fmt.Errorf("%w: pin_artifacts requires a conclusion or judgment field", domain.ErrInvalidArgument)
		}
		seen := make(map[domain.ArtifactRef]bool, len(req.PinArtifacts))
		for _, ref := range req.PinArtifacts {
			if ref.RunID == "" || ref.Name == "" || seen[ref] {
				return result, fmt.Errorf("%w: pin_artifacts needs a run_id and a name in each item, without repeats", domain.ErrInvalidArgument)
			}
			seen[ref] = true
		}
	}
	if req.CompareQuery != nil && req.EvidenceID == "" {
		return result, fmt.Errorf("%w: compare_query requires evidence_id", domain.ErrInvalidArgument)
	}
	if req.Transition != "" && !req.Transition.Valid() {
		return result, fmt.Errorf("%w: judgment transition %q", domain.ErrInvalidArgument, req.Transition)
	}
	if req.Transition == domain.JudgmentTransitionInitial && req.SupersedesJudgmentID != "" {
		return result, fmt.Errorf("%w: an initial judgment cannot supersede another judgment", domain.ErrInvalidArgument)
	}
	planID := req.PlanID
	if req.CompareQuery != nil && req.CompareQuery.PlanID != "" {
		if planID != "" && planID != req.CompareQuery.PlanID {
			return result, fmt.Errorf("%w: plan_id %q does not match compare_query plan %q", domain.ErrInvalidArgument, planID, req.CompareQuery.PlanID)
		}
		planID = req.CompareQuery.PlanID
	}
	bindings, digest, err := conclusionComparisons(req, planID)
	if err != nil {
		return result, err
	}

	h.lifecycleMu.RLock()
	defer h.lifecycleMu.RUnlock()
	exp, err := h.store.GetExperimentByName(ctx, req.ExperimentName)
	if err != nil {
		return result, err
	}
	// Resolve the target before any mutable plan, evidence or predecessor
	// lookups. The Store repeats the request ID check for concurrent writers.
	if req.ClientRequestID != "" {
		rec, found, err := h.store.FindConclusionByClientRequestID(ctx, exp.ID, req.ClientRequestID)
		if err != nil {
			return result, err
		}
		if found {
			var target *domain.Variant
			if req.VariantName != "" {
				v, err := h.store.GetVariantByName(ctx, exp.ID, req.VariantName)
				if err != nil && !errors.Is(err, domain.ErrNotFound) {
					return result, err
				}
				if err == nil {
					target = &v
				}
			}
			if rec.EvidenceRequestDigest == digest && rec.ExperimentID == exp.ID && ((req.VariantName == "" && rec.VariantID == "") || (target != nil && target.ID == rec.VariantID)) {
				return transport.ConcludeResponse{Experiment: &exp, Variant: target, Record: &rec, Existed: true}, nil
			}
			return result, fmt.Errorf("%w: client_request_id %q already recorded for a different target; use a unique ID that includes the target, such as <exp>-<var>-<id>", domain.ErrConflict, req.ClientRequestID)
		}
	}
	if err := refuseOldName("experiment", req.ExperimentName, exp.DisplayName()); err != nil {
		return result, err
	}
	// The query may name the experiment by any of its names. It stores the initial name.
	for _, binding := range bindings {
		if q := binding.ref.CompareQuery; q != nil && q.Experiment != "" {
			named, err := h.store.GetExperimentByName(ctx, q.Experiment)
			if errors.Is(err, domain.ErrNotFound) || (err == nil && named.ID != exp.ID) {
				return result, fmt.Errorf("%w: compare_query experiment %q is not experiment %q", domain.ErrInvalidArgument, q.Experiment, exp.DisplayName())
			}
			if err != nil {
				return result, err
			}
		}
	}
	var variantID, variantName string
	if req.VariantName != "" {
		variant, err := h.store.GetVariantByName(ctx, exp.ID, req.VariantName)
		if errors.Is(err, domain.ErrNotFound) {
			if armErr := h.rejectArmTarget(ctx, exp, req.VariantName); armErr != nil {
				return result, armErr
			}
		}
		if err == nil {
			err = refuseOldName("variant", req.VariantName, variant.DisplayName())
		}
		if err != nil {
			return result, err
		}
		variantID, variantName = variant.ID, variant.Name
		if planID != "" {
			p, err := h.store.GetPlanByID(ctx, planID)
			if err != nil {
				return result, err
			}
			saved, err := decodeSavedPlanSpec(p)
			if err != nil {
				return result, err
			}
			if saved.PlanSpec.HasArms() {
				return result, fmt.Errorf("%w: Named Arm conclusions for plan %s cannot target variant %q; record at experiment scope with --plan and --evidence-id", domain.ErrInvalidArgument, planID, req.VariantName)
			}
		}
	}

	// Only append a conclusion_recorded event when conclusion or structured judgment fields are provided
	// (or when client_request_id is supplied for idempotent recording). A note-only update preserves
	// legacy behavior without polluting judgment history.
	shouldRecord := hasJudgment || req.ClientRequestID != "" || (req.Conclusion != nil && *req.Conclusion != "")
	var record *domain.ConclusionRecord
	if shouldRecord {
		record = &domain.ConclusionRecord{
			ClientRequestID:       req.ClientRequestID,
			EvidenceRequestDigest: digest,
			ExperimentID:          exp.ID,
			ExperimentName:        exp.Name,
			VariantID:             variantID,
			VariantName:           variantName,
			Decision:              req.Decision,
			Rationale:             req.Rationale,
			Limitations:           slices.Clone(req.Limitations),
			NextQuestions:         slices.Clone(req.NextQuestions),
			EvidenceStatus:        domain.EvidenceStatusUnrecorded,
		}
		if req.Note != nil {
			record.Note = *req.Note
		}
		if req.Conclusion != nil {
			record.Conclusion = *req.Conclusion
		}
		if req.EvidenceID != "" {
			record.EvidenceStatus = domain.EvidenceStatusRecorded
			record.EvidenceID = req.EvidenceID
		}
		// Leave implicit predecessors empty for resolution inside RecordConclusion.
		record.SupersedesJudgmentID, record.Transition, record.TransitionReason = req.SupersedesJudgmentID, req.Transition, req.TransitionReason
		if record.SupersedesJudgmentID != "" && record.Transition == "" {
			record.Transition = domain.JudgmentTransitionRevised
		}
		record.PlanID = planID
		// The comparison of a plan-scoped evidence query verifies the plan design inside the transaction.
		if planID != "" && (req.EvidenceID == "" || bindings[0].request.PlanID != planID) {
			if record.DesignVerificationStatus, err = h.judgmentPlanDesignStatus(ctx, exp, planID); err != nil {
				return result, err
			}
		}
	}

	research := h.research()
	var beforeCommit func(*store.Tx) error
	if req.EvidenceID != "" {
		if slices.ContainsFunc(bindings, func(b conclusionComparison) bool { return b.request.PlanID != "" }) {
			research.inputs = &conclusionInputs{}
		}
		beforeCommit = func(tx *store.Tx) error {
			// RecordConclusion has already verified both target IDs, replay and
			// lineage. Recheck writable names and use this snapshot's experiment config.
			currentExp, err := tx.GetExperimentByID(ctx, exp.ID)
			if err != nil {
				return err
			}
			if err := refuseOldName("experiment", req.ExperimentName, currentExp.DisplayName()); err != nil {
				return err
			}
			if variantID != "" {
				v, err := tx.GetVariantByName(ctx, exp.ID, req.VariantName)
				if err != nil {
					return err
				}
				if v.ID != variantID {
					return fmt.Errorf("%w: variant target changed", domain.ErrConflict)
				}
				if err := refuseOldName("variant", req.VariantName, v.DisplayName()); err != nil {
					return err
				}
			}
			// Each input-discovery retry starts from an empty set of snapshots.
			more := make([]domain.CompareEvidence, 0, len(req.MoreEvidence))
			for i, binding := range bindings {
				ref := binding.ref
				out, err := research.buildComparison(ctx, tx, currentExp, binding.request, true, nil)
				if err != nil {
					return err
				}
				if out.Evidence == nil {
					return fmt.Errorf("%w: stale evidence_id %s: no observations match the comparison", domain.ErrConflict, ref.EvidenceID)
				}
				current := *out.Evidence
				if req.VariantName != "" && current.Query.Mode == "arms" {
					return fmt.Errorf("%w: Named Arm evidence cannot be bound to variant %q; record at experiment scope with --plan and --evidence-id", domain.ErrInvalidArgument, req.VariantName)
				}
				if current.EvidenceID != ref.EvidenceID {
					return h.staleEvidenceError(ctx, exp.ID, ref.EvidenceID, current)
				}
				if q := ref.CompareQuery; q != nil && (q.Mode != "" && q.Mode != current.Query.Mode || q.BaselineArm != "" && current.Query.Mode != "arms") {
					return fmt.Errorf("%w: compare_query does not match the comparison mode", domain.ErrInvalidArgument)
				}
				if i > 0 {
					if current.Interpretation == nil {
						current.Interpretation = out.Report.Interpretation
					}
					if current.DesignVerification == nil {
						current.DesignVerification = freezeSecondaryVerification(out.DesignVerification)
					}
					more = append(more, current)
					continue
				}
				record.Evidence = &current
				record.Interpretation = out.Report.Interpretation
				if out.DesignVerification != nil {
					record.DesignVerificationStatus = out.DesignVerification.Status
				}
			}
			if len(more) > 0 {
				record.MoreEvidence = more
			}
			return nil
		}
	}

	params := store.RecordConclusionParams{
		ExperimentID: exp.ID,
		VariantID:    variantID,
		Note:         req.Note,
		Conclusion:   req.Conclusion,
		Record:       record,
		PinArtifacts: req.PinArtifacts,
		HasFile: func(path string, size int64) bool {
			info, err := os.Stat(path)
			return err == nil && info.Mode().IsRegular() && info.Size() == size
		},
		BeforeCommit: beforeCommit,
	}
	// Discover inputs using the same comparison pipeline. A missing input
	// aborts before any writes. Release SQLite for I/O and restart from
	// RecordConclusion so a concurrent replay or new predecessor wins.
	var saved store.RecordConclusionResult
	for {
		saved, err = h.store.RecordConclusion(ctx, params)
		if err != errConclusionInputs {
			break
		}
		if ctx.Err() != nil {
			return result, ctx.Err()
		}
		research.inputs.load(ctx, research)
	}
	if err != nil {
		return result, err
	}
	if saved.Record != nil && !saved.Existed {
		planID := saved.Record.PlanID
		if planID == "" && saved.Record.Evidence != nil {
			planID = saved.Record.Evidence.Query.PlanID
		}
		h.notifyEvents(domain.Run{ExperimentID: exp.ID, CreatedByPlanID: planID})
	}
	expCopy := saved.Experiment
	return transport.ConcludeResponse{
		Experiment: &expCopy,
		Variant:    saved.Variant,
		Record:     saved.Record,
		Existed:    saved.Existed,
	}, nil
}

// judgmentPlanDesignStatus checks that planID belongs to exp and returns its current observed design status.
func (h *Hub) judgmentPlanDesignStatus(ctx context.Context, exp domain.Experiment, planID string) (domain.DesignVerificationStatus, error) {
	plan, err := h.store.GetPlanByID(ctx, planID)
	if err != nil {
		return "", err
	}
	if plan.ExperimentID != exp.ID {
		return "", fmt.Errorf("%w: plan %q does not belong to experiment %q", domain.ErrInvalidArgument, planID, exp.DisplayName())
	}
	saved, err := decodeSavedPlanSpec(plan)
	if saved.Scratch {
		return "", fmt.Errorf("%w: scratch plan %s cannot be linked to a judgment", domain.ErrPrecondition, planID)
	}
	if err != nil || saved.PlanSpec.Research == nil {
		return "", err
	}
	runs, err := h.research().planRuns(ctx, planID, saved, nil)
	if err != nil {
		return "", err
	}
	verification, err := h.research().verifyPlanObservedWithSpec(ctx, plan, saved, runs, researchNeedsConfigs(saved.PlanSpec.Research), nil)
	if err != nil || verification == nil {
		return "", err
	}
	return verification.Status, nil
}

// rejectArmTarget explains that a conclude target named like a Named Arm cannot resolve.
func (h *Hub) rejectArmTarget(ctx context.Context, exp domain.Experiment, name string) error {
	plans, err := h.store.ListPlans(ctx, exp.ID)
	if err != nil {
		return err
	}
	for _, plan := range plans {
		saved, err := decodeSavedPlanSpec(plan)
		if err != nil {
			return err
		}
		if saved.Scratch {
			continue
		}
		if _, ok := armByName(saved.PlanSpec, name); ok {
			return fmt.Errorf("%w: %q is a Named Arm of plan %s, not a Variant; arms are plan-scoped, so record the conclusion on experiment %q with --plan and --evidence-id",
				domain.ErrInvalidArgument, name, plan.ID, exp.DisplayName())
		}
	}
	return nil
}

const (
	evidenceV1Prefix = "cmp:v1:"
	evidenceV2Prefix = "cmp:v2:"
)

func evidenceVersion(id string) string {
	switch {
	case strings.HasPrefix(id, evidenceV1Prefix):
		return "cmp:v1"
	case strings.HasPrefix(id, evidenceV2Prefix):
		return "cmp:v2"
	}
	return ""
}

func (h *Hub) staleEvidenceError(ctx context.Context, experimentID, expectedID string, current domain.CompareEvidence) error {
	if want, got := evidenceVersion(expectedID), evidenceVersion(current.EvidenceID); want != "" && want != got {
		return fmt.Errorf("%w: evidence_id %s is %s evidence, but the compare query gives %s evidence %s; re-run compare with the same options before concluding",
			domain.ErrConflict, expectedID, want, got, current.EvidenceID)
	}
	// The evidence names variants by their initial names. The error shows the current ones.
	variants, err := h.store.ListVariants(ctx, experimentID, true)
	if err != nil {
		return err
	}
	shown := make(map[string]string, len(variants))
	for _, v := range variants {
		shown[v.Name] = v.DisplayName()
	}
	display := func(initial string) string { return cmp.Or(shown[initial], initial) }
	relabel := func(ev domain.CompareEvidence) domain.CompareEvidence {
		ev.Rows = slices.Clone(ev.Rows)
		for i := range ev.Rows {
			ev.Rows[i].VariantName = display(ev.Rows[i].VariantName)
		}
		ev.Warnings = slices.Clone(ev.Warnings)
		for i := range ev.Warnings {
			ev.Warnings[i].VariantName = display(ev.Warnings[i].VariantName)
		}
		return ev
	}
	if expected, ok := h.research().lookupEvidence(ctx, experimentID, expectedID); ok {
		diff := compare.DiffEvidence(relabel(expected), relabel(current))
		detail := compare.FormatEvidenceChanges(diff)
		if detail != "" {
			return fmt.Errorf("%w: compare evidence changed (expected %s, current %s): %s",
				domain.ErrConflict, expectedID, current.EvidenceID, detail)
		}
	}
	var currentRows []string
	for _, row := range current.Rows {
		label := fmt.Sprintf("%s@r%d", display(row.VariantName), row.Revision)
		if row.ArmName != "" {
			label = row.ArmName + "[" + label + "]"
		}
		if key := domain.CanonicalGroupValuesKey(row.GroupValues); key != "" {
			label += key
		}
		if row.StepName != "" {
			label += "/" + row.StepName
		}
		currentRows = append(currentRows, fmt.Sprintf("%s(succeeded=%d,failed=%d,active=%d)",
			label, row.SucceededCount, row.FailedCount, row.ActiveCount))
	}
	summary := "no rows"
	if len(currentRows) > 0 {
		summary = strings.Join(currentRows, ", ")
	}
	return fmt.Errorf("%w: compare evidence changed (expected %s, current %s); current comparison has %s; re-run compare before concluding",
		domain.ErrConflict, expectedID, current.EvidenceID, summary)
}

// A single request can reuse files of immutable successful runs and diffs
// of immutable commit pairs. Never reuse ledger rows across transactions.
var errConclusionInputs = errors.New("conclusion needs external inputs")

type conclusionInputs struct {
	configs  map[string]runConfig
	failures map[string]error
	pending  []string
	stats    briefCache
	diff     diffStatKey
}

func (in *conclusionInputs) load(ctx context.Context, s *researchService) {
	if in.configs == nil {
		in.configs = make(map[string]runConfig)
	}
	for _, id := range in.pending {
		if _, ok := in.configs[id]; ok {
			continue
		}
		cfg, err := s.readRunConfig(id)
		if err != nil {
			if in.failures == nil {
				in.failures = make(map[string]error)
			}
			in.failures[id] = err
			break
		}
		in.configs[id] = cfg
	}
	in.pending = nil
	if key := in.diff; key.fromCommit != "" {
		s.briefDiffStat(ctx, key.fromCommit, key.toCommit, &in.stats)
		in.diff = diffStatKey{}
	}
}
