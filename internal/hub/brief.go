package hub

import (
	"cmp"
	"context"
	"fmt"
	"io/fs"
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

func (c *briefCache) latestEvidence() *domain.CompareEvidence {
	return c.latestEvidenceExcludingPlan("")
}

func (c *briefCache) latestEvidenceExcludingPlan(excludePlanID string) *domain.CompareEvidence {
	for i := len(c.records) - 1; i >= 0; i-- {
		if c.records[i].Evidence != nil && (excludePlanID == "" || c.records[i].PlanID != excludePlanID) {
			return c.records[i].Evidence
		}
	}
	return nil
}

func (c *briefCache) getNodes(ctx context.Context, s *researchService) map[string]domain.Node {
	if !c.nodesLoaded {
		nodes, _ := s.store.ListNodes(ctx, true)
		c.nodesByID = make(map[string]domain.Node, len(nodes))
		for _, n := range nodes {
			c.nodesByID[n.ID] = n
		}
		c.nodesLoaded = true
	}
	return c.nodesByID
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

func (s *researchService) briefVariantRevision(ctx context.Context, variantID string, revision int, cache *briefCache) (domain.VariantRevision, bool) {
	key := variantRevKey{variantID: variantID, revision: revision}
	if cache != nil {
		if rev, ok := cache.variantRevs[key]; ok {
			return rev, true
		}
		if cache.missingRevs[key] {
			return domain.VariantRevision{}, false
		}
	}
	rev, err := s.store.GetVariantRevision(ctx, variantID, revision)
	if err != nil {
		if cache != nil {
			if cache.missingRevs == nil {
				cache.missingRevs = make(map[variantRevKey]bool)
			}
			cache.missingRevs[key] = true
		}
		return domain.VariantRevision{}, false
	}
	if cache != nil {
		if cache.variantRevs == nil {
			cache.variantRevs = make(map[variantRevKey]domain.VariantRevision)
		}
		cache.variantRevs[key] = rev
	}
	return rev, true
}

func (s *researchService) Brief(ctx context.Context, req transport.BriefRequest) (domain.BriefReport, error) {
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

	if req.VariantName != "" {
		target, err := s.store.GetVariantByName(ctx, exp.ID, req.VariantName)
		if err != nil {
			return domain.BriefReport{}, err
		}
		variantsByID[target.ID] = target
		history := s.buildJudgmentHistory(ctx, exp, &target, varRecords[target.ID], variantsByID, cache)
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
		report.CurrentNames, err = reportCurrentNames(ctx, s.store, exp, report)
		return report, err
	}

	history := s.buildJudgmentHistory(ctx, exp, nil, expRecords, variantsByID, cache)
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
		latest := s.latestVariantJudgment(ctx, exp, v, varRecords[v.ID], variantsByID, cache)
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
	report.CurrentNames, err = reportCurrentNames(ctx, s.store, exp, report)
	return report, err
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
				(j.SupersedesJudgmentID == source.ID || slices.Contains(q.AddressedByPlans, judgmentPlanID(j)))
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
			entry.PrimaryMetric = research.PrimaryMetric
			entry.SideEffectMetrics = slices.Clone(research.SideEffectMetrics)

			runs, err := s.planRuns(ctx, plan.ID, cache)
			if err != nil {
				return nil, err
			}
			verification, err := s.verifyPlanObservedWithSpec(ctx, plan, saved, runs, researchNeedsConfigs(research), nil, cache)
			if err != nil {
				return nil, err
			}
			if verification != nil {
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

// judgmentPlanID returns the plan a judgment links, falling back to the plan of its evidence query.
func judgmentPlanID(rec domain.ConclusionRecord) string {
	if rec.PlanID == "" && rec.Evidence != nil {
		return rec.Evidence.Query.PlanID
	}
	return rec.PlanID
}

// latestVariantJudgment enriches only the most recent judgment for a variant in an experiment-level brief.
func (s *researchService) latestVariantJudgment(ctx context.Context, exp domain.Experiment, v domain.Variant, records []domain.ConclusionRecord, variantsByID map[string]domain.Variant, cache *briefCache) *domain.BriefJudgment {
	if len(records) > 0 {
		latest := s.enrichJudgment(ctx, records[len(records)-1], false, variantsByID, cache)
		return &latest
	}
	if v.Conclusion == "" {
		return nil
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
	return &legacy
}

func (s *researchService) buildJudgmentHistory(ctx context.Context, exp domain.Experiment, target *domain.Variant, records []domain.ConclusionRecord, variantsByID map[string]domain.Variant, cache *briefCache) []domain.BriefJudgment {
	history := make([]domain.BriefJudgment, 0, len(records)+1)
	for _, rec := range records {
		history = append(history, s.enrichJudgment(ctx, rec, false, variantsByID, cache))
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
	return history
}

func (s *researchService) enrichJudgment(ctx context.Context, rec domain.ConclusionRecord, legacy bool, variantsByID map[string]domain.Variant, cache *briefCache) domain.BriefJudgment {
	judgment := domain.BriefJudgment{Record: rec, Legacy: legacy}
	if rec.Evidence == nil {
		return judgment
	}
	judgment.CodeDrift = s.computeBriefCodeDriftCached(ctx, rec.Evidence, variantsByID, "", cache)
	judgment.RunAvailability = s.computeBriefRunAvailability(ctx, rec.Evidence, cache)
	return judgment
}

func (s *researchService) computeBriefCodeDriftCached(ctx context.Context, ev *domain.CompareEvidence, variantsByID map[string]domain.Variant, onlyVariantName string, cache *briefCache) []domain.BriefCodeDrift {
	type driftKey struct {
		variantID string
		revision  int
	}
	seen := make(map[driftKey]bool)
	var entries []domain.BriefCodeDrift
	for _, row := range ev.Rows {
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
			if rev, ok := s.briefVariantRevision(ctx, row.VariantID, row.Revision, cache); ok {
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
				entry.DiffStat = s.briefDiffStat(ctx, judgedCommit, current.SnapshotCommit, cache)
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
	return entries
}

func (s *researchService) computeBriefRunAvailability(ctx context.Context, ev *domain.CompareEvidence, cache *briefCache) []domain.BriefRunAvailability {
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
	slices.Sort(runIDs)

	var uncachedIDs []string
	for _, id := range runIDs {
		if cache == nil {
			uncachedIDs = append(uncachedIDs, id)
		} else if _, ok := cache.runAvail[id]; !ok {
			uncachedIDs = append(uncachedIDs, id)
		}
	}
	var runsByID map[string]domain.Run
	if len(uncachedIDs) > 0 {
		runsByID, _ = getRunsMap(ctx, s.store, uncachedIDs, cache)
	}

	out := make([]domain.BriefRunAvailability, 0, len(runIDs))
	for _, id := range runIDs {
		var cached cachedRunAvail
		var ok bool
		if cache != nil {
			cached, ok = cache.runAvail[id]
		}
		if !ok {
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

			if artifacts, err := s.store.ListArtifactsByRun(ctx, id); err == nil && len(artifacts) > 0 {
				locsByArt, _ := s.store.ListArtifactLocationsByRun(ctx, id)
				var nodesByID map[string]domain.Node
				if cache != nil {
					nodesByID = cache.getNodes(ctx, s)
				} else {
					nodes, _ := s.store.ListNodes(ctx, true)
					nodesByID = make(map[string]domain.Node, len(nodes))
					for _, n := range nodes {
						nodesByID[n.ID] = n
					}
				}
				for _, art := range artifacts {
					retrievable := false
					for _, loc := range locsByArt[art.ID] {
						if loc.State != domain.ArtifactLocationStatePresent {
							continue
						}
						if loc.LocationKind == domain.ArtifactLocationKindHub {
							if _, statErr := os.Stat(loc.AbsPath); statErr == nil {
								retrievable = true
								break
							}
						} else {
							node, known := nodesByID[loc.NodeID]
							if known && node.Mode == domain.NodeModeLocal {
								if _, statErr := os.Stat(loc.AbsPath); statErr == nil {
									retrievable = true
									break
								}
							} else if !known || node.Status == domain.NodeStatusOnline || node.Status == domain.NodeStatusDraining {
								retrievable = true
								break
							}
						}
					}
					if retrievable {
						cached.retrievableArtifacts = append(cached.retrievableArtifacts, art.Name)
					} else {
						cached.missingArtifacts = append(cached.missingArtifacts, art.Name)
					}
				}
				slices.Sort(cached.retrievableArtifacts)
				slices.Sort(cached.missingArtifacts)
			}
			if cache != nil {
				if cache.runAvail == nil {
					cache.runAvail = make(map[string]cachedRunAvail, len(runIDs))
				}
				cache.runAvail[id] = cached
			}
		}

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
	return out
}

func (s *researchService) listCollectedRunFiles(runID string) (bool, []string) {
	dir := filepath.Join(s.home, "runs", runID)
	info, err := os.Stat(dir)
	if err != nil || !info.IsDir() {
		return false, nil
	}
	var files []string
	_ = filepath.WalkDir(dir, func(path string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil || d.IsDir() {
			return nil
		}
		rel, err := filepath.Rel(dir, path)
		if err == nil {
			files = append(files, filepath.ToSlash(rel))
		}
		return nil
	})
	slices.Sort(files)
	return true, files
}
