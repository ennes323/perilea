package hub

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"io/fs"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"github.com/ennes323/perilea/internal/domain"
	"github.com/ennes323/perilea/internal/transport"
)

type diffStatKey struct {
	fromCommit string
	toCommit   string
}

type variantRevKey struct {
	variantID string
	revision  int
}

type cachedRunAvail struct {
	hasRun                 bool
	status                 domain.RunStatus
	supersededBy           string
	stepName               string
	revision               *int
	storedMetricsAvailable bool
	hubRunDirPresent       bool
	collectedFiles         []string
	retrievableArtifacts   []string
	missingArtifacts       []string
}

type briefCache struct {
	variantsByID      map[string]domain.Variant
	allVariants       []domain.Variant
	allVariantsLoaded bool
	records           []domain.ConclusionRecord
	recordsByID       map[string]domain.ConclusionRecord
	nodesByID         map[string]domain.Node
	nodesLoaded       bool
	targets           displayedTargets
	runs              map[string]domain.Run
	missingRuns       map[string]bool
	runAvail          map[string]cachedRunAvail
	diffStats         map[diffStatKey]string
	variantRevs       map[variantRevKey]domain.VariantRevision
	missingRevs       map[variantRevKey]bool
}

func newBriefCache(variantsByID map[string]domain.Variant, records []domain.ConclusionRecord) *briefCache {
	return &briefCache{
		variantsByID: variantsByID,
		records:      records,
	}
}

func (c *briefCache) getAllVariants(ctx context.Context, s *researchService, experimentID string) ([]domain.Variant, error) {
	if !c.allVariantsLoaded {
		variants, err := s.store.ListVariants(ctx, experimentID, true)
		if err != nil {
			return nil, err
		}
		c.allVariants = variants
		c.allVariantsLoaded = true
	}
	return c.allVariants, nil
}

func (c *briefCache) conclusionByID(id string) (domain.ConclusionRecord, bool) {
	if c.recordsByID == nil {
		c.recordsByID = make(map[string]domain.ConclusionRecord, len(c.records))
		for _, rec := range c.records {
			c.recordsByID[rec.ID] = rec
		}
	}
	rec, ok := c.recordsByID[id]
	return rec, ok
}

func (c *briefCache) latestEvidenceExcludingPlan(excludePlanID string) []domain.CompareEvidenceRow {
	for i := len(c.records) - 1; i >= 0; i-- {
		if c.records[i].Evidence != nil && !judgmentReferencesPlan(c.records[i], excludePlanID) {
			return judgmentRows(c.records[i])
		}
	}
	return nil
}

func (c *briefCache) getNodes(ctx context.Context, s *researchService) (map[string]domain.Node, error) {
	if !c.nodesLoaded {
		nodes, err := s.store.ListNodes(ctx, true)
		if err != nil {
			return nil, err
		}
		c.nodesByID = make(map[string]domain.Node, len(nodes))
		for _, n := range nodes {
			c.nodesByID[n.ID] = n
		}
		c.nodesLoaded = true
	}
	return c.nodesByID, nil
}

func (s *researchService) briefDiffStat(ctx context.Context, fromCommit, toCommit string, cache *briefCache) string {
	key := diffStatKey{fromCommit: fromCommit, toCommit: toCommit}
	if cache != nil {
		if stat, ok := cache.diffStats[key]; ok {
			return stat
		}
	}
	var stat string
	if raw, err := s.git.DiffStat(ctx, fromCommit, toCommit); err == nil {
		stat = strings.TrimSpace(raw)
	}
	if cache != nil {
		if cache.diffStats == nil {
			cache.diffStats = make(map[diffStatKey]string)
		}
		cache.diffStats[key] = stat
	}
	return stat
}

func (s *researchService) briefVariantRevision(ctx context.Context, variantID string, revision int, cache *briefCache) (domain.VariantRevision, bool, error) {
	key := variantRevKey{variantID: variantID, revision: revision}
	if cache != nil {
		if rev, ok := cache.variantRevs[key]; ok {
			return rev, true, nil
		}
		if cache.missingRevs[key] {
			return domain.VariantRevision{}, false, nil
		}
	}
	rev, err := s.store.GetVariantRevision(ctx, variantID, revision)
	if err != nil && !errors.Is(err, domain.ErrNotFound) {
		return domain.VariantRevision{}, false, err
	}
	if err != nil {
		if cache != nil {
			if cache.missingRevs == nil {
				cache.missingRevs = make(map[variantRevKey]bool)
			}
			cache.missingRevs[key] = true
		}
		return domain.VariantRevision{}, false, nil
	}
	if cache != nil {
		if cache.variantRevs == nil {
			cache.variantRevs = make(map[variantRevKey]domain.VariantRevision)
		}
		cache.variantRevs[key] = rev
	}
	return rev, true, nil
}

func (s *researchService) Brief(ctx context.Context, req transport.BriefRequest) (domain.BriefReport, error) {
	if req.Detail != "" && req.Detail != "full" && req.Detail != "summary" {
		return domain.BriefReport{}, fmt.Errorf("%w: invalid brief detail %q", domain.ErrInvalidArgument, req.Detail)
	}
	if req.ExperimentName == "" {
		return domain.BriefReport{}, fmt.Errorf("%w: experiment name is required", domain.ErrInvalidArgument)
	}
	exp, err := s.store.GetExperimentByName(ctx, req.ExperimentName)
	if err != nil {
		return domain.BriefReport{}, err
	}
	variants, err := s.store.ListVariants(ctx, exp.ID, false)
	if err != nil {
		return domain.BriefReport{}, err
	}
	variantsByID := make(map[string]domain.Variant, len(variants))
	for _, v := range variants {
		variantsByID[v.ID] = v
	}

	if req.JudgmentID != "" {
		return s.judgmentBrief(ctx, exp, req, variantsByID)
	}
	records, err := s.store.ListConclusions(ctx, exp.ID, "")
	if err != nil {
		return domain.BriefReport{}, err
	}
	var expRecords []domain.ConclusionRecord
	var varRecords map[string][]domain.ConclusionRecord
	for _, rec := range records {
		if rec.VariantID == "" {
			expRecords = append(expRecords, rec)
		} else {
			if varRecords == nil {
				varRecords = make(map[string][]domain.ConclusionRecord)
			}
			varRecords[rec.VariantID] = append(varRecords[rec.VariantID], rec)
		}
	}
	cache := newBriefCache(variantsByID, records)
	cache.targets = newTargets(exp.Name)

	if req.VariantName != "" {
		target, err := s.store.GetVariantByName(ctx, exp.ID, req.VariantName)
		if err != nil {
			return domain.BriefReport{}, err
		}
		variantsByID[target.ID] = target
		cache.targets.variants[target.Name] = true
		if err := s.loadBriefAvailability(ctx, cache, varRecords[target.ID], nil, nil); err != nil {
			return domain.BriefReport{}, err
		}
		history, err := s.buildJudgmentHistory(ctx, exp, &target, varRecords[target.ID], variantsByID, cache)
		if err != nil {
			return domain.BriefReport{}, err
		}
		report := domain.BriefReport{
			Experiment: exp,
			Variant:    &target,
			History:    history,
		}
		if len(history) > 0 {
			latest := history[len(history)-1]
			report.LatestJudgment = &latest
		}
		if err := s.addBriefContinuity(ctx, &report, exp.ID, target.Name, varRecords[target.ID], cache); err != nil {
			return domain.BriefReport{}, err
		}
		return s.finishBrief(ctx, report, cache, req.Detail)
	}

	if err := s.loadBriefAvailability(ctx, cache, expRecords, variants, varRecords); err != nil {
		return domain.BriefReport{}, err
	}
	history, err := s.buildJudgmentHistory(ctx, exp, nil, expRecords, variantsByID, cache)
	if err != nil {
		return domain.BriefReport{}, err
	}
	report := domain.BriefReport{
		Experiment: exp,
		History:    history,
		Variants:   make([]domain.BriefVariantSummary, 0, len(variants)),
	}
	if len(history) > 0 {
		latest := history[len(history)-1]
		report.LatestJudgment = &latest
	}
	for _, v := range variants {
		cache.targets.variants[v.Name] = true
		latest, err := s.latestVariantJudgment(ctx, exp, v, varRecords[v.ID], variantsByID, cache)
		if err != nil {
			return domain.BriefReport{}, err
		}
		summary := domain.BriefVariantSummary{
			VariantID:      v.ID,
			VariantName:    v.Name,
			Revision:       v.Revision,
			SnapshotCommit: v.SnapshotCommit,
			CodeTreeHash:   v.CodeTreeHash,
			Note:           v.Note,
			Conclusion:     v.Conclusion,
		}
		if latest != nil {
			summary.LatestJudgment = latest
			summary.EvidenceStatus = latest.Record.EvidenceStatus
		}
		report.Variants = append(report.Variants, summary)
	}
	if err := s.addBriefContinuity(ctx, &report, exp.ID, "", records, cache); err != nil {
		return domain.BriefReport{}, err
	}
	return s.finishBrief(ctx, report, cache, req.Detail)
}

// A targeted read returns the full selected judgment once, even if it is no longer
// the latest. Avoid enriching other judgments or synthesizing a legacy conclusion.
func (s *researchService) judgmentBrief(ctx context.Context, exp domain.Experiment, req transport.BriefRequest, variants map[string]domain.Variant) (domain.BriefReport, error) {
	rec, found, err := s.store.FindConclusionByID(ctx, exp.ID, req.JudgmentID)
	if err != nil {
		return domain.BriefReport{}, err
	}
	report := domain.BriefReport{Experiment: exp}
	if found && (req.VariantName != "" || rec.VariantID != "") {
		var v domain.Variant
		if req.VariantName != "" {
			v, err = s.store.GetVariantByName(ctx, exp.ID, req.VariantName)
		} else {
			v, err = s.store.GetVariantByID(ctx, rec.VariantID)
		}
		if err != nil {
			return domain.BriefReport{}, err
		}
		found = v.ExperimentID == exp.ID && v.ID == rec.VariantID
		variants[v.ID] = v
		report.Variant = &v
	}
	if !found {
		return domain.BriefReport{}, fmt.Errorf("%w: judgment %q", domain.ErrNotFound, req.JudgmentID)
	}
	cache := newBriefCache(variants, nil)
	cache.targets = newTargets(exp.Name)
	if err := s.loadBriefAvailability(ctx, cache, []domain.ConclusionRecord{rec}, nil, nil); err != nil {
		return domain.BriefReport{}, err
	}
	j, err := s.enrichJudgment(ctx, rec, false, variants, cache)
	if err != nil {
		return domain.BriefReport{}, err
	}
	report.History = []domain.BriefJudgment{j}
	return s.finishBrief(ctx, report, cache, "full")
}

func (s *researchService) finishBrief(ctx context.Context, report domain.BriefReport, cache *briefCache, detail string) (domain.BriefReport, error) {
	names, err := reportCurrentNames(ctx, s.store, report.Experiment, cache.targets)
	report.CurrentNames = names
	if err != nil || detail != "summary" {
		return report, err
	}
	if report.LatestJudgment != nil && report.LatestJudgment.Record.ID != "" {
		report.LatestJudgmentID = report.LatestJudgment.Record.ID
		report.LatestJudgment = nil
	} else if report.LatestJudgment != nil {
		summarizeJudgment(&report.LatestJudgment.Record)
	}
	for i := range report.History {
		summarizeJudgment(&report.History[i].Record)
	}
	// Experiment history contains experiment judgments only. Keep variant detail
	// separately so a variant decision cannot become the experiment's latest.
	for i := range report.Variants {
		v := &report.Variants[i]
		if v.LatestJudgment == nil {
			continue
		}
		j := *v.LatestJudgment
		summarizeJudgment(&j.Record)
		if j.Record.ID == "" {
			v.LatestJudgment = &j
			continue
		}
		v.LatestJudgmentID = j.Record.ID
		v.LatestJudgment = nil
		report.VariantJudgments = append(report.VariantJudgments, j)
	}
	return report, nil
}

func summarizeJudgment(rec *domain.ConclusionRecord) {
	rec.MoreEvidence = slices.Clone(rec.MoreEvidence)
	for i := range rec.MoreEvidence {
		ev := &rec.MoreEvidence[i]
		ev.Interpretation = summaryInterpretation(ev.Interpretation)
	}
	if ev := rec.Evidence; ev != nil && ev.Version == 2 && ev.Interpretation != nil {
		projected := *ev
		projected.Interpretation = summaryInterpretation(ev.Interpretation)
		rec.Evidence = &projected
		rec.Interpretation = nil
	} else {
		rec.Interpretation = summaryInterpretation(rec.Interpretation)
	}
}

func summaryInterpretation(in *domain.CompareInterpretation) *domain.CompareInterpretation {
	if in == nil {
		return nil
	}
	count := 0
	for _, l := range in.Limitations {
		if l.Kind == domain.LimitationSmallSampleSize {
			count++
		}
	}
	if count < 2 {
		return in
	}
	out := *in
	out.Limitations = make([]domain.CompareLimitation, 0, len(in.Limitations)-count+1)
	for _, l := range in.Limitations {
		if l.Kind != domain.LimitationSmallSampleSize {
			out.Limitations = append(out.Limitations, l)
		}
	}
	out.Limitations = append(out.Limitations, domain.CompareLimitation{Kind: domain.LimitationSmallSampleSize, Message: fmt.Sprintf("small_sample_size (%d comparisons)", count)})
	return &out
}

// addBriefContinuity fills LinkedPlans, Lineage, and OpenQuestions from report.History.
// scopeRecords are the judgments whose plan references make a plan relevant to the brief.
func (s *researchService) addBriefContinuity(ctx context.Context, report *domain.BriefReport, experimentID, variantName string, scopeRecords []domain.ConclusionRecord, cache *briefCache) error {
	judgments := make([]domain.ConclusionRecord, 0, len(report.History))
	for _, j := range report.History {
		if !j.Legacy {
			judgments = append(judgments, j.Record)
		}
	}
	linked, err := s.briefLinkedPlans(ctx, experimentID, variantName, scopeRecords, judgments, cache)
	if err != nil {
		return err
	}
	report.LinkedPlans = linked

	if len(judgments) > 0 {
		report.Lineage = make([]domain.BriefLineageEntry, 0, len(judgments))
	}
	for _, j := range judgments {
		entry := domain.BriefLineageEntry{
			JudgmentID: j.ID, EventSeq: j.EventSeq, RecordedAt: j.RecordedAt, VariantName: j.VariantName,
			PlanID: judgmentPlanID(j), Decision: j.Decision, Transition: j.Transition,
			SupersedesJudgmentID: j.SupersedesJudgmentID, TransitionReason: j.TransitionReason,
			EvidenceID: j.EvidenceID, EvidenceStatus: j.EvidenceStatus,
		}
		for _, plan := range linked {
			if plan.FollowsJudgmentID == j.ID {
				entry.FollowUpPlanIDs = append(entry.FollowUpPlanIDs, plan.PlanID)
			}
		}
		report.Lineage = append(report.Lineage, entry)
	}

	// The latest judgment that asks a question becomes its source.
	var questions []domain.BriefOpenQuestion
	var sources map[string]domain.ConclusionRecord
	for _, j := range judgments {
		for _, q := range j.NextQuestions {
			q = strings.TrimSpace(q)
			if q == "" {
				continue
			}
			if sources == nil {
				sources = make(map[string]domain.ConclusionRecord)
			}
			if _, seen := sources[q]; !seen {
				questions = append(questions, domain.BriefOpenQuestion{Question: q})
			}
			sources[q] = j
		}
	}
	for i := range questions {
		q := &questions[i]
		source := sources[q.Question]
		q.SourceJudgmentID = source.ID
		for _, plan := range linked {
			if slices.ContainsFunc(plan.AddressesQuestions, func(a string) bool {
				return strings.EqualFold(strings.TrimSpace(a), q.Question)
			}) {
				q.AddressedByPlans = append(q.AddressedByPlans, plan.PlanID)
			}
		}
		// A question resolves only when at least one linked plan addressed it and a later judgment recorded the outcome.
		q.Resolved = len(q.AddressedByPlans) > 0 && slices.ContainsFunc(judgments, func(j domain.ConclusionRecord) bool {
			return j.EventSeq > source.EventSeq &&
				(j.SupersedesJudgmentID == source.ID || slices.ContainsFunc(q.AddressedByPlans, func(id string) bool { return judgmentReferencesPlan(j, id) }))
		})
	}
	report.OpenQuestions = questions
	return nil
}

// briefLinkedPlans returns, oldest first, the plans with research intent or a judgment reference.
// A variant brief keeps only plans that name the variant in variants or arms[].code, use it as baseline,
// follow or are referenced by its judgments.
func (s *researchService) briefLinkedPlans(ctx context.Context, experimentID, variantName string, scopeRecords, judgments []domain.ConclusionRecord, cache *briefCache) ([]domain.BriefLinkedPlan, error) {
	plans, err := s.store.ListPlans(ctx, experimentID)
	if err != nil || len(plans) == 0 {
		return nil, err
	}
	slices.SortFunc(plans, func(a, b domain.Plan) int {
		return cmp.Or(a.CreatedAt.Compare(b.CreatedAt), cmp.Compare(a.ID, b.ID))
	})
	referenced := make(map[string]bool)
	for _, rec := range scopeRecords {
		for _, ev := range rec.MoreEvidence {
			if id := ev.Query.PlanID; id != "" {
				referenced[id] = true
			}
		}
		if id := judgmentPlanID(rec); id != "" {
			referenced[id] = true
		}
	}
	judgmentIDs := make(map[string]bool, len(judgments))
	for _, j := range judgments {
		judgmentIDs[j.ID] = true
	}

	var linked []domain.BriefLinkedPlan
	for _, plan := range plans {
		var saved domain.SavedPlanSpec
		if err := domain.UnmarshalJSONNumbers(plan.Spec, &saved); err != nil {
			return nil, err
		}
		if saved.Scratch {
			continue
		}
		research := saved.PlanSpec.Research
		if research == nil && !referenced[plan.ID] {
			continue
		}
		usesCode := slices.Contains(saved.PlanSpec.Variants, variantName) ||
			slices.ContainsFunc(saved.PlanSpec.Arms, func(arm domain.PlanArmSpec) bool { return arm.Code == variantName })
		if variantName != "" && !referenced[plan.ID] && !usesCode &&
			(research == nil || (research.Baseline != variantName && !judgmentIDs[research.FollowsJudgmentID])) {
			continue
		}
		entry := domain.BriefLinkedPlan{PlanID: plan.ID, Name: plan.Name, Status: plan.Status, CreatedAt: plan.CreatedAt}
		if research != nil {
			entry.FollowsJudgmentID = research.FollowsJudgmentID
			entry.Hypothesis = research.Hypothesis
			entry.AlternativeHypotheses = slices.Clone(research.AlternativeHypotheses)
			entry.AddressesQuestions = slices.Clone(research.AddressesQuestions)
			entry.Baseline = research.Baseline
			if !saved.HasArms() {
				cache.targets.variants[entry.Baseline] = true
			}
			entry.PrimaryMetric = research.PrimaryMetric
			entry.SideEffectMetrics = slices.Clone(research.SideEffectMetrics)

			runs, err := s.planRuns(ctx, plan.ID, saved, cache)
			if err != nil {
				return nil, err
			}
			verification, err := s.verifyPlanObservedWithSpec(ctx, plan, saved, runs, researchNeedsConfigs(research), cache)
			if err != nil {
				return nil, err
			}
			if verification != nil {
				if len(runs) == 0 && plan.Status == domain.PlanStatusCancelled && verification.Status == domain.DesignVerificationPending {
					// Named arm verification reads slots directly and deliberately returns no planRuns.
					bound := false
					if saved.HasArms() {
						slots, err := s.store.ListPlanSlots(ctx, plan.ID)
						if err != nil {
							return nil, err
						}
						bound = slices.ContainsFunc(slots, func(slot domain.PlanSlot) bool { return slot.CurrentRunID != "" })
					}
					if !bound {
						entry.DesignVerificationReason = displayCancelledDesign(plan, verification)
					}
				}
				entry.DesignVerificationStatus = verification.Status
				entry.AcceptanceSummary = acceptanceSummary(verification.AcceptanceResults)
			}
		}
		linked = append(linked, entry)
	}
	return linked, nil
}

func acceptanceSummary(results []domain.AcceptanceResult) string {
	if len(results) == 0 {
		return ""
	}
	counts := make(map[string]int)
	for _, r := range results {
		counts[r.Status]++
	}
	summary := fmt.Sprintf("%d passed, %d failed, %d unverified", counts["passed"], counts["failed"], counts["unverified"])
	if n := counts["condition_mismatch"]; n > 0 {
		summary += fmt.Sprintf(", %d condition_mismatch", n)
	}
	return summary
}

func judgmentReferencesPlan(rec domain.ConclusionRecord, id string) bool {
	return id != "" && (judgmentPlanID(rec) == id || slices.ContainsFunc(rec.MoreEvidence, func(ev domain.CompareEvidence) bool { return ev.Query.PlanID == id }))
}

// Drift is keyed by variant and revision across all frozen rows.
func judgmentRows(rec domain.ConclusionRecord) []domain.CompareEvidenceRow {
	if rec.Evidence == nil {
		return nil
	}
	if len(rec.MoreEvidence) == 0 {
		return rec.Evidence.Rows
	}
	rows := slices.Clone(rec.Evidence.Rows)
	for _, ev := range rec.MoreEvidence {
		rows = append(rows, ev.Rows...)
	}
	return rows
}

// judgmentPlanID returns the plan a judgment links, falling back to the plan of its evidence query.
func judgmentPlanID(rec domain.ConclusionRecord) string {
	if rec.PlanID == "" && rec.Evidence != nil {
		return rec.Evidence.Query.PlanID
	}
	return rec.PlanID
}

// latestVariantJudgment enriches only the most recent judgment for a variant in an experiment-level brief.
func (s *researchService) latestVariantJudgment(ctx context.Context, exp domain.Experiment, v domain.Variant, records []domain.ConclusionRecord, variantsByID map[string]domain.Variant, cache *briefCache) (*domain.BriefJudgment, error) {
	if len(records) > 0 {
		latest, err := s.enrichJudgment(ctx, records[len(records)-1], false, variantsByID, cache)
		return &latest, err
	}
	if v.Conclusion == "" {
		return nil, nil
	}
	legacy := domain.BriefJudgment{
		Record: domain.ConclusionRecord{
			ExperimentID:   exp.ID,
			ExperimentName: exp.Name,
			VariantID:      v.ID,
			VariantName:    v.Name,
			Note:           v.Note,
			Conclusion:     v.Conclusion,
			EvidenceStatus: domain.EvidenceStatusUnrecorded,
		},
		Legacy: true,
	}
	return &legacy, nil
}

func (s *researchService) buildJudgmentHistory(ctx context.Context, exp domain.Experiment, target *domain.Variant, records []domain.ConclusionRecord, variantsByID map[string]domain.Variant, cache *briefCache) ([]domain.BriefJudgment, error) {
	history := make([]domain.BriefJudgment, 0, len(records)+1)
	for _, rec := range records {
		j, err := s.enrichJudgment(ctx, rec, false, variantsByID, cache)
		if err != nil {
			return nil, err
		}
		history = append(history, j)
	}
	liveConclusion, liveNote := exp.Conclusion, exp.Note
	if target != nil {
		liveConclusion, liveNote = target.Conclusion, target.Note
	}
	if liveConclusion != "" {
		matched := slices.ContainsFunc(history, func(j domain.BriefJudgment) bool {
			return j.Record.Conclusion == liveConclusion
		})
		if !matched {
			legacyRec := domain.ConclusionRecord{
				ExperimentID:   exp.ID,
				ExperimentName: exp.Name,
				Note:           liveNote,
				Conclusion:     liveConclusion,
				EvidenceStatus: domain.EvidenceStatusUnrecorded,
			}
			if target != nil {
				legacyRec.VariantID, legacyRec.VariantName = target.ID, target.Name
			}
			legacyJudgment := domain.BriefJudgment{Record: legacyRec, Legacy: true}
			// Prepend so a pre-existing legacy conclusion remains visible as unrecorded without
			// shadowing newer recorded judgments; when history is empty, it becomes the latest judgment.
			history = append([]domain.BriefJudgment{legacyJudgment}, history...)
		}
	}
	return history, nil
}

func (s *researchService) enrichJudgment(ctx context.Context, rec domain.ConclusionRecord, legacy bool, variantsByID map[string]domain.Variant, cache *briefCache) (domain.BriefJudgment, error) {
	judgment := domain.BriefJudgment{Record: rec, Legacy: legacy}
	cache.targets.variants[rec.VariantName] = true
	cache.targets.comparison(nil, nil, rec.Interpretation)
	for _, ev := range rec.Snapshots() {
		cache.targets.variants[ev.Query.BaselineVariant] = true
		for _, row := range ev.Rows {
			cache.targets.variants[row.VariantName] = true
		}
		cache.targets.comparison(ev.Cohorts, ev.Warnings, ev.Interpretation)
		cache.targets.design(ev.DesignVerification, ev.Query.Mode == "arms")
	}
	rows := judgmentRows(rec)
	if rows == nil {
		return judgment, nil
	}
	var err error
	judgment.CodeDrift, err = s.computeBriefCodeDriftCached(ctx, rows, variantsByID, "", cache)
	if err != nil {
		return judgment, err
	}
	judgment.RunAvailability, err = s.computeBriefRunAvailability(ctx, rec.Evidence, cache, rec.MoreEvidence...)
	return judgment, err
}

func (s *researchService) computeBriefCodeDriftCached(ctx context.Context, rows []domain.CompareEvidenceRow, variantsByID map[string]domain.Variant, onlyVariantName string, cache *briefCache) ([]domain.BriefCodeDrift, error) {
	type driftKey struct {
		variantID string
		revision  int
	}
	seen := make(map[driftKey]bool)
	var entries []domain.BriefCodeDrift
	for _, row := range rows {
		if onlyVariantName != "" && row.VariantName != onlyVariantName {
			continue
		}
		key := driftKey{variantID: row.VariantID, revision: row.Revision}
		if seen[key] {
			continue
		}
		seen[key] = true

		judgedCommit := row.SnapshotCommit
		judgedTree := row.CodeTreeHash
		if judgedCommit == "" || judgedTree == "" {
			rev, ok, err := s.briefVariantRevision(ctx, row.VariantID, row.Revision, cache)
			if err != nil {
				return nil, err
			}
			if ok {
				if judgedCommit == "" {
					judgedCommit = rev.SnapshotCommit
				}
				if judgedTree == "" {
					judgedTree = rev.CodeTreeHash
				}
			}
		}

		current, ok := variantsByID[row.VariantID]
		if !ok {
			if fetched, err := s.store.GetVariantByID(ctx, row.VariantID); err == nil {
				current = fetched
				ok = true
			} else if !errors.Is(err, domain.ErrNotFound) {
				return nil, err
			}
		}
		entry := domain.BriefCodeDrift{
			VariantID:      row.VariantID,
			VariantName:    row.VariantName,
			JudgedRevision: row.Revision,
			JudgedCommit:   judgedCommit,
			JudgedTreeHash: judgedTree,
		}
		if ok {
			entry.CurrentRevision = current.Revision
			entry.CurrentCommit = current.SnapshotCommit
			entry.CurrentTreeHash = current.CodeTreeHash
			entry.Changed = current.Revision != row.Revision ||
				(judgedTree != "" && current.CodeTreeHash != judgedTree) ||
				(judgedCommit != "" && current.SnapshotCommit != judgedCommit)
			sameTree := judgedTree != "" && current.CodeTreeHash != "" && judgedTree == current.CodeTreeHash
			if entry.Changed && judgedCommit != "" && current.SnapshotCommit != "" &&
				judgedCommit != current.SnapshotCommit && !sameTree && s.git != nil {
				if in := s.inputs; in != nil {
					key := diffStatKey{judgedCommit, current.SnapshotCommit}
					stat, ok := in.stats.diffStats[key]
					if !ok {
						in.diff = key
						return nil, errConclusionInputs
					}
					entry.DiffStat = stat
				} else {
					entry.DiffStat = s.briefDiffStat(ctx, judgedCommit, current.SnapshotCommit, cache)
				}
			}
		}
		entries = append(entries, entry)
	}
	slices.SortFunc(entries, func(a, b domain.BriefCodeDrift) int {
		return cmp.Or(
			cmp.Compare(a.VariantName, b.VariantName),
			cmp.Compare(b.JudgedRevision, a.JudgedRevision),
			cmp.Compare(a.VariantID, b.VariantID),
		)
	})
	return entries, nil
}

func visitEvidenceRuns(ev *domain.CompareEvidence, addRun func(string, domain.CompareEvidenceRow)) {
	for _, row := range ev.Rows {
		for _, id := range row.RunIDs {
			addRun(id, row)
		}
		for _, id := range row.FailedRunIDs {
			addRun(id, row)
		}
		for _, id := range row.ActiveRunIDs {
			addRun(id, row)
		}
		for _, stat := range row.Metrics {
			for _, v := range stat.Values {
				addRun(v.RunID, row)
			}
		}
	}
}

// Batch the exact judgments that will be displayed. An experiment brief
// includes only the latest judgment per visible variant.
func (s *researchService) loadBriefAvailability(ctx context.Context, cache *briefCache, history []domain.ConclusionRecord, variants []domain.Variant, byVariant map[string][]domain.ConclusionRecord) error {
	ids := make(map[string]bool)
	add := func(id string, _ domain.CompareEvidenceRow) {
		if id != "" {
			ids[id] = true
		}
	}
	for i := range history {
		for _, ev := range history[i].Snapshots() {
			visitEvidenceRuns(ev, add)
		}
	}
	for _, v := range variants {
		records := byVariant[v.ID]
		if len(records) > 0 {
			for _, ev := range records[len(records)-1].Snapshots() {
				visitEvidenceRuns(ev, add)
			}
		}
	}
	return s.loadRunAvailability(ctx, slices.Sorted(maps.Keys(ids)), cache)
}

func (s *researchService) loadRunAvailability(ctx context.Context, ids []string, cache *briefCache) error {
	if len(ids) == 0 {
		return nil
	}
	runsByID, err := getRunsMap(ctx, s.store, ids, cache)
	if err != nil {
		return err
	}
	artifactsByRun, err := s.store.ListArtifactsByRunIDs(ctx, ids)
	if err != nil {
		return err
	}
	var artifactIDs []string
	for _, artifacts := range artifactsByRun {
		for _, art := range artifacts {
			artifactIDs = append(artifactIDs, art.ID)
		}
	}
	var locsByArt map[string][]domain.ArtifactLocation
	if len(artifactIDs) > 0 {
		locsByArt, err = s.store.ListArtifactLocationsByArtifactIDs(ctx, artifactIDs)
		if err != nil {
			return err
		}
	}
	if cache.runAvail == nil {
		cache.runAvail = make(map[string]cachedRunAvail, len(ids))
	}
	for _, id := range ids {
		var cached cachedRunAvail
		if run, found := runsByID[id]; found {
			cached.hasRun = true
			cached.status = run.Status
			cached.supersededBy = run.SupersededBy
			cached.stepName = run.StepName
			cached.revision = run.VariantRevision
			trimmed := strings.TrimSpace(string(run.Metrics))
			cached.storedMetricsAvailable = trimmed != "" && trimmed != "null" && trimmed != "{}"
		}
		cached.hubRunDirPresent, cached.collectedFiles = s.listCollectedRunFiles(id)
		if artifacts := artifactsByRun[id]; len(artifacts) > 0 {
			nodesByID, err := cache.getNodes(ctx, s)
			if err != nil {
				return err
			}
			for _, art := range artifacts {
				if briefRetrievable(locsByArt[art.ID], nodesByID) {
					cached.retrievableArtifacts = append(cached.retrievableArtifacts, art.Name)
				} else {
					cached.missingArtifacts = append(cached.missingArtifacts, art.Name)
				}
			}
			slices.Sort(cached.retrievableArtifacts)
			slices.Sort(cached.missingArtifacts)
		}
		cache.runAvail[id] = cached
	}
	return nil
}

func (s *researchService) computeBriefRunAvailability(ctx context.Context, ev *domain.CompareEvidence, cache *briefCache, more ...domain.CompareEvidence) ([]domain.BriefRunAvailability, error) {
	type runHint struct {
		variantName string
		revision    int
		stepName    string
	}
	hints := make(map[string]runHint)
	var runIDs []string
	addRun := func(id string, row domain.CompareEvidenceRow) {
		if id == "" {
			return
		}
		if _, exists := hints[id]; exists {
			return
		}
		hints[id] = runHint{variantName: row.VariantName, revision: row.Revision, stepName: row.StepName}
		runIDs = append(runIDs, id)
	}
	visitEvidenceRuns(ev, addRun)
	for i := range more {
		visitEvidenceRuns(&more[i], addRun)
	}
	slices.Sort(runIDs)
	if cache == nil {
		cache = &briefCache{}
	}
	var uncachedIDs []string
	for _, id := range runIDs {
		if _, ok := cache.runAvail[id]; !ok {
			uncachedIDs = append(uncachedIDs, id)
		}
	}
	if err := s.loadRunAvailability(ctx, uncachedIDs, cache); err != nil {
		return nil, err
	}
	out := make([]domain.BriefRunAvailability, 0, len(runIDs))
	for _, id := range runIDs {
		cached := cache.runAvail[id]
		hint := hints[id]
		avail := domain.BriefRunAvailability{
			RunID:                  id,
			VariantName:            hint.variantName,
			Revision:               hint.revision,
			StepName:               hint.stepName,
			HubRunDirPresent:       cached.hubRunDirPresent,
			CollectedFiles:         slices.Clone(cached.collectedFiles),
			RetrievableArtifacts:   slices.Clone(cached.retrievableArtifacts),
			MissingArtifacts:       slices.Clone(cached.missingArtifacts),
			StoredMetricsAvailable: cached.storedMetricsAvailable,
		}
		if cached.hasRun {
			avail.Status = cached.status
			avail.SupersededBy = cached.supersededBy
			if cached.stepName != "" {
				avail.StepName = cached.stepName
			}
			if cached.revision != nil {
				avail.Revision = *cached.revision
			}
		}
		out = append(out, avail)
	}
	return out, nil
}

// Filesystem availability is best effort. An inaccessible location must
// neither hide other copies nor prevent reading the ledger history.
func briefRetrievable(locs []domain.ArtifactLocation, nodes map[string]domain.Node) bool {
	for _, loc := range locs {
		if loc.State != domain.ArtifactLocationStatePresent {
			continue
		}
		if loc.LocationKind == domain.ArtifactLocationKindWorker {
			node, known := nodes[loc.NodeID]
			if !known {
				continue
			}
			if node.Mode.IsRemote() {
				if node.Status == domain.NodeStatusOnline || node.Status == domain.NodeStatusDraining {
					return true
				}
				continue
			}
			if node.Mode != domain.NodeModeLocal {
				continue
			}
		} else if loc.LocationKind != domain.ArtifactLocationKindHub {
			continue
		}
		if info, err := os.Stat(loc.AbsPath); err == nil && info.Mode().IsRegular() {
			return true
		}
	}
	return false
}

func (s *researchService) listCollectedRunFiles(runID string) (bool, []string) {
	dir := filepath.Join(s.home, "runs", runID)
	if info, err := os.Stat(dir); err != nil || !info.IsDir() {
		return false, nil
	}
	var files []string
	_ = filepath.WalkDir(dir, func(path string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil || !d.Type().IsRegular() {
			return nil
		}
		if rel, err := filepath.Rel(dir, path); err == nil {
			files = append(files, filepath.ToSlash(rel))
		}
		return nil
	})
	slices.Sort(files)
	return true, files
}
