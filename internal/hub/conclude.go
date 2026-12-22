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
	compareReq := transport.CompareRequest{ExperimentName: req.ExperimentName}
	if q := req.CompareQuery; q != nil {
		if q.BaselineVariant != "" && q.BaselineArm != "" && q.BaselineVariant != q.BaselineArm {
			return result, fmt.Errorf("%w: compare_query baseline_variant %q and baseline_arm %q differ", domain.ErrInvalidArgument, q.BaselineVariant, q.BaselineArm)
		}
		// A frozen Named Arm query names its baseline as baseline_arm.
		compareReq.PlanID, compareReq.BaselineVariant, compareReq.StepName = q.PlanID, cmp.Or(q.BaselineVariant, q.BaselineArm), q.StepName
		compareReq.AllRevisions, compareReq.GroupBy, compareReq.BaselineValue = q.AllRevisions, q.GroupBy, q.BaselineValue
		compareReq.IncludeArchived = q.IncludeArchived
	}
	if strings.HasPrefix(req.EvidenceID, evidenceV1Prefix) && (len(compareReq.GroupBy) > 0 || len(compareReq.BaselineValue) > 0) {
		return result, fmt.Errorf("%w: cmp:v1 evidence_id cannot bind a group_by or baseline_value comparison", domain.ErrInvalidArgument)
	}

	h.lifecycleMu.RLock()
	defer h.lifecycleMu.RUnlock()
	exp, err := h.store.GetExperimentByName(ctx, req.ExperimentName)
	if err != nil {
		return result, err
	}
	// A replay returns the recorded judgment even under the names it was first sent with.
	replay := false
	if req.ClientRequestID != "" {
		records, err := h.store.ListConclusions(ctx, exp.ID, "")
		if err != nil {
			return result, err
		}
		replay = slices.ContainsFunc(records, func(r domain.ConclusionRecord) bool { return r.ClientRequestID == req.ClientRequestID })
	}
	if !replay {
		if err := refuseOldName("experiment", req.ExperimentName, exp.DisplayName()); err != nil {
			return result, err
		}
	}
	// The query may name the experiment by any of its names. It stores the initial name.
	if q := req.CompareQuery; q != nil && q.Experiment != "" {
		named, err := h.store.GetExperimentByName(ctx, q.Experiment)
		if errors.Is(err, domain.ErrNotFound) || (err == nil && named.ID != exp.ID) {
			return result, fmt.Errorf("%w: compare_query experiment %q is not experiment %q", domain.ErrInvalidArgument, q.Experiment, exp.DisplayName())
		}
		if err != nil {
			return result, err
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
		if err == nil && !replay {
			err = refuseOldName("variant", req.VariantName, variant.DisplayName())
		}
		if err != nil {
			return result, err
		}
		variantID, variantName = variant.ID, variant.Name
		if planID != "" {
			if p, err := h.store.GetPlanByID(ctx, planID); err == nil {
				if saved, err := decodeSavedPlanSpec(p); err == nil && saved.PlanSpec.HasArms() {
					return result, fmt.Errorf("%w: Named Arm conclusions for plan %s cannot target variant %q; record at experiment scope with --plan and --evidence-id", domain.ErrInvalidArgument, planID, req.VariantName)
				}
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
			ClientRequestID: req.ClientRequestID,
			ExperimentID:    exp.ID,
			ExperimentName:  exp.Name,
			VariantID:       variantID,
			VariantName:     variantName,
			Decision:        req.Decision,
			Rationale:       req.Rationale,
			Limitations:     slices.Clone(req.Limitations),
			NextQuestions:   slices.Clone(req.NextQuestions),
			EvidenceStatus:  domain.EvidenceStatusUnrecorded,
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
		if err := h.linkJudgmentTransition(ctx, exp.ID, variantID, req, record); err != nil {
			return result, err
		}
		record.PlanID = planID
		// The comparison of a plan-scoped evidence query verifies the plan design inside the transaction.
		if planID != "" && (req.EvidenceID == "" || compareReq.PlanID != planID) {
			if record.DesignVerificationStatus, err = h.judgmentPlanDesignStatus(ctx, exp, planID); err != nil {
				return result, err
			}
		}
	}

	var beforeCommit func(*store.Tx) error
	if req.EvidenceID != "" {
		beforeCommit = func(tx *store.Tx) error {
			out, err := h.research().buildComparison(ctx, tx, exp, compareReq, true)
			if err != nil {
				return err
			}
			current := *out.Evidence
			if req.VariantName != "" && current.Query.Mode == "arms" {
				return fmt.Errorf("%w: Named Arm evidence cannot be bound to variant %q; record at experiment scope with --plan and --evidence-id", domain.ErrInvalidArgument, req.VariantName)
			}
			if current.EvidenceID != req.EvidenceID {
				return h.staleEvidenceError(ctx, exp.ID, req.EvidenceID, current)
			}
			record.Evidence = &current
			record.Interpretation = out.Report.Interpretation
			if out.DesignVerification != nil {
				record.DesignVerificationStatus = out.DesignVerification.Status
			}
			return nil
		}
	}

	saved, err := h.store.RecordConclusion(ctx, store.RecordConclusionParams{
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
	})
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

// linkJudgmentTransition sets the predecessor and transition of record from req.
// A non-initial transition without an explicit predecessor links the latest judgment of the same target.
func (h *Hub) linkJudgmentTransition(ctx context.Context, experimentID, variantID string, req transport.ConcludeRequest, record *domain.ConclusionRecord) error {
	record.SupersedesJudgmentID = req.SupersedesJudgmentID
	record.Transition = req.Transition
	record.TransitionReason = req.TransitionReason
	switch {
	case record.SupersedesJudgmentID != "" && record.Transition == "":
		record.Transition = domain.JudgmentTransitionRevised
	case record.SupersedesJudgmentID == "" && record.Transition != "" && record.Transition != domain.JudgmentTransitionInitial:
		latestID, err := h.store.GetLatestConclusionID(ctx, experimentID, variantID)
		if err != nil {
			return err
		}
		if variantID != "" {
			record.SupersedesJudgmentID = latestID
		} else if latestID != "" {
			// GetLatestConclusionID with empty variantID spans all records; confirm target match.
			rec, found, err := h.store.FindConclusionByID(ctx, experimentID, latestID)
			if err != nil {
				return err
			}
			if found && rec.VariantID == "" {
				record.SupersedesJudgmentID = latestID
			} else {
				records, err := h.store.ListConclusions(ctx, experimentID, "")
				if err != nil {
					return err
				}
				for i := len(records) - 1; i >= 0; i-- {
					if records[i].VariantID == "" {
						record.SupersedesJudgmentID = records[i].ID
						break
					}
				}
			}
		}
		if record.SupersedesJudgmentID == "" {
			return fmt.Errorf("%w: transition %q requires an earlier judgment of the same target", domain.ErrInvalidArgument, record.Transition)
		}
	}
	return nil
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
	if err != nil || saved.PlanSpec.Research == nil {
		return "", err
	}
	runs, err := h.research().planRuns(ctx, planID, nil)
	if err != nil {
		return "", err
	}
	verification, err := h.research().verifyPlanObservedWithSpec(ctx, plan, saved, runs, researchNeedsConfigs(saved.PlanSpec.Research), nil, nil)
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
