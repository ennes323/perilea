package hub

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"maps"
	"slices"
	"strings"

	"github.com/ennes323/perilea/internal/compare"
	"github.com/ennes323/perilea/internal/domain"
	"github.com/ennes323/perilea/internal/store"
	"github.com/ennes323/perilea/internal/transport"
)

// comparisonReader is the ledger view of one comparison: the store, or the snapshot of a write transaction.
type comparisonReader interface {
	GetPlanByID(ctx context.Context, id string) (domain.Plan, error)
	ListPlans(ctx context.Context, experimentID string, statuses ...domain.PlanStatus) ([]domain.Plan, error)
	ListPlanSlots(ctx context.Context, planID string) ([]domain.PlanSlot, error)
	ListExperimentMatrixSlots(ctx context.Context, experimentID, stepName string) ([]domain.PlanSlot, error)
	ListRunsFiltered(ctx context.Context, filter store.RunFilter) ([]domain.Run, error)
	GetRunsByIDs(ctx context.Context, ids []string) (map[string]domain.Run, error)
	ListRunDepsByRunIDs(ctx context.Context, ids []string) (map[string][]domain.RunDep, error)
	ListVariants(ctx context.Context, experimentID string, includeArchived bool) ([]domain.Variant, error)
	GetVariantByName(ctx context.Context, experimentID, name string) (domain.Variant, error)
}

var (
	_ comparisonReader = (*store.Store)(nil)
	_ comparisonReader = (*store.Tx)(nil)
)

func (s *researchService) Compare(ctx context.Context, req transport.CompareRequest) (domain.CompareReport, error) {
	exp, err := s.store.GetExperimentByName(ctx, req.ExperimentName)
	if err != nil {
		return domain.CompareReport{}, err
	}
	out, err := s.buildComparison(ctx, s.store, exp, req, false, nil)
	if err != nil {
		return domain.CompareReport{}, err
	}
	if out.Evidence != nil {
		s.evidence.put(*out.Evidence)
	}
	report := *out.Report
	report.CurrentNames, err = reportCurrentNames(ctx, s.store, exp, compareTargets(report))
	return report, err
}

// CompareBatch evaluates each plan independently. Capture the query before
// Build even for empty reports, which have no frozen evidence.
func (h *Hub) CompareBatch(ctx context.Context, req transport.CompareBatchRequest) ([]transport.CompareBatchItem, error) {
	if err := req.Validate(); err != nil {
		return nil, err
	}
	exp, err := h.store.GetExperimentByName(ctx, req.ExperimentName)
	if err != nil {
		return nil, err
	}
	s := h.research()
	batch := make([]transport.CompareBatchItem, 0, len(req.PlanIDs))
	for _, id := range req.PlanIDs {
		one := req.CompareRequest
		one.PlanID = id
		var item transport.CompareBatchItem
		out, err := s.buildComparison(ctx, s.store, exp, one, true, &item.Query)
		if err != nil {
			return nil, fmt.Errorf("plan %s: %w", id, err)
		}
		if out.Evidence != nil {
			s.evidence.put(*out.Evidence)
			item.Query, item.EvidenceID = out.Evidence.Query, out.Evidence.EvidenceID
		}
		// The flag is part of the caller's selection, but plan hashes deliberately
		// ignore it because a fixed plan always includes its archived variants.
		item.Query.IncludeArchived = req.IncludeArchived
		item.Report = *out.Report
		item.Report.DesignVerification = out.DesignVerification
		item.Report.CurrentNames, err = reportCurrentNames(ctx, s.store, exp, compareTargets(item.Report))
		if err != nil {
			return nil, err
		}
		batch = append(batch, item)
	}
	return batch, nil
}

func compareTargets(report domain.CompareReport) displayedTargets {
	t := newTargets(report.Experiment)
	t.variants[report.BaselineVariant] = true
	for _, row := range report.Rows {
		t.variants[row.VariantName] = true
	}
	t.comparison(report.Cohorts, report.Warnings, report.Interpretation)
	t.design(report.DesignVerification, report.Mode == "arms")
	return t
}

func (t displayedTargets) comparison(cohorts []domain.CompareCohort, warnings []domain.CompareDriftWarning, interp *domain.CompareInterpretation) {
	for _, c := range cohorts {
		if c.EffectiveBaseline != nil {
			t.variants[c.EffectiveBaseline.VariantName] = true
		}
		for _, a := range c.Arms {
			t.variants[a.VariantName] = true
		}
	}
	for _, w := range warnings {
		t.variants[w.VariantName] = true
	}
	if interp == nil {
		return
	}
	t.variants[interp.BaselineVariant] = true
	for _, c := range interp.CellBreakdowns {
		t.variants[c.VariantName] = true
	}
	for _, m := range interp.MissingMetrics {
		t.variants[m.VariantName] = true
	}
	for _, p := range interp.Paired {
		t.variants[p.VariantName] = true
		t.variants[p.BaselineVariant] = true
	}
	for _, s := range interp.SideEffects {
		t.variants[s.VariantName] = true
	}
	for _, l := range interp.Limitations {
		t.variants[l.VariantName] = true
	}
}

// buildComparison is the one comparison pipeline of compare and conclude. With verify, a
// cmp:v1 plan comparison also verifies the plan design over all of its slots.
func (s *researchService) buildComparison(ctx context.Context, r comparisonReader, exp domain.Experiment, req transport.CompareRequest, verify bool, selected *domain.CompareQuery) (compare.BuildOutput, error) {
	if len(req.BaselineValue) > 0 && len(req.GroupBy) == 0 {
		return compare.BuildOutput{}, fmt.Errorf("%w: baseline_value requires group_by", domain.ErrInvalidArgument)
	}
	if req.PlanID == "" {
		if len(req.GroupBy) > 0 {
			return compare.BuildOutput{}, fmt.Errorf("%w: group_by requires plan_id", domain.ErrInvalidArgument)
		}
		return s.buildExperimentComparison(ctx, r, exp, req)
	}
	plan, err := r.GetPlanByID(ctx, req.PlanID)
	if err != nil {
		return compare.BuildOutput{}, err
	}
	if plan.ExperimentID != exp.ID {
		return compare.BuildOutput{}, fmt.Errorf("%w: plan %q does not belong to experiment %q", domain.ErrInvalidArgument, req.PlanID, exp.DisplayName())
	}
	saved, err := decodeSavedPlanSpec(plan)
	if err != nil {
		return compare.BuildOutput{}, err
	}
	if saved.Scratch {
		return compare.BuildOutput{}, fmt.Errorf("%w: scratch plan %s cannot supply comparison evidence", domain.ErrPrecondition, plan.ID)
	}
	// A Named Arm baseline names an arm, which a rename does not change.
	if !saved.HasArms() {
		baseline, err := baselineVariant(ctx, r, exp.ID, req.BaselineVariant)
		if err != nil {
			return compare.BuildOutput{}, err
		}
		req.BaselineVariant = baseline.Name
	}
	groupBy, err := planGroupBy(saved.PlanSpec, req.GroupBy, req.BaselineValue)
	if err != nil {
		return compare.BuildOutput{}, err
	}
	variants, err := r.ListVariants(ctx, exp.ID, true)
	if err != nil {
		return compare.BuildOutput{}, err
	}
	if !saved.HasArms() && len(groupBy) == 0 {
		return s.buildLegacyPlanComparison(ctx, r, exp, plan, saved, variants, req, verify, selected)
	}
	return s.buildPlanComparison(ctx, r, exp, plan, saved, variants, req, groupBy, nil, selected)
}

// buildLegacyPlanComparison keeps cmp:v1 for unaffected, ungrouped variant plans.
// Archived variants stay, because the plan names them.
func (s *researchService) buildLegacyPlanComparison(ctx context.Context, r comparisonReader, exp domain.Experiment, plan domain.Plan, saved domain.SavedPlanSpec,
	variants []domain.Variant, req transport.CompareRequest, verify bool, selected *domain.CompareQuery) (compare.BuildOutput, error) {
	runs, err := r.ListRunsFiltered(ctx, store.RunFilter{
		ExperimentID: exp.ID, PlanID: plan.ID, Scope: domain.RunScopeMatrix, StepName: req.StepName,
	})
	if err != nil {
		return compare.BuildOutput{}, err
	}
	spec := saved.PlanSpec
	observations := legacyObservations(variants, runs, "", true, req.AllRevisions)
	// Only changed semantics cross the version boundary. Use the same all-slot
	// verification path as grouped comparisons on both reads and writes.
	if (spec.Research != nil && len(spec.Research.MetricDirections) > 0) || needsStatusV2(observations) {
		return s.buildPlanComparison(ctx, r, exp, plan, saved, variants, req, nil, observations, selected)
	}
	configs := newRunConfigs(s)
	if researchHasConditionCriteria(spec.Research) {
		if err := configs.applyAll(observations); err != nil {
			return compare.BuildOutput{}, err
		}
	}
	build := compare.BuildRequest{
		Query: domain.CompareQuery{
			Experiment: exp.Name, PlanID: plan.ID, BaselineVariant: req.BaselineVariant, StepName: req.StepName, AllRevisions: req.AllRevisions,
		},
		Observations: observations, PlanSpec: &spec,
	}
	if verify && spec.Research != nil {
		all, err := planSlotObservations(ctx, r, plan, spec, variantsByID(variants), "")
		if err != nil {
			return compare.BuildOutput{}, err
		}
		if researchNeedsConfigs(spec.Research) {
			if err := configs.applyAll(all); err != nil {
				return compare.BuildOutput{}, err
			}
		}
		if build.BaselineDriftFindings, err = s.baselineDriftFindings(ctx, exp.ID, plan.ID, saved, nil); err != nil {
			return compare.BuildOutput{}, err
		}
		build.VerificationObservations = all
	}
	if selected != nil {
		*selected = build.Query
	}
	return compare.Build(build)
}

func needsStatusV2(observations []compare.Observation) bool {
	for _, o := range observations {
		if o.Run.Status == domain.RunStatusBlocked || (o.Run.Status == domain.RunStatusCancelled &&
			slices.ContainsFunc(o.Run.Warnings, func(w string) bool { return strings.HasPrefix(w, "shared_gpu:") })) {
			return true
		}
	}
	return false
}

// buildPlanComparison builds the cmp:v2 comparison of one plan.
func (s *researchService) buildPlanComparison(ctx context.Context, r comparisonReader, exp domain.Experiment, plan domain.Plan, saved domain.SavedPlanSpec,
	variants []domain.Variant, req transport.CompareRequest, groupBy []string, legacy []compare.Observation, selected *domain.CompareQuery) (compare.BuildOutput, error) {
	spec := saved.PlanSpec
	cohort := domain.CompareCohort{CohortID: planCohortID(plan.ID), PlanID: plan.ID, PlanName: plan.Name}
	query := domain.CompareQuery{Experiment: exp.Name, PlanID: plan.ID, StepName: req.StepName, AllRevisions: req.AllRevisions}
	input := compare.CohortInput{PlanSpec: &spec}
	if spec.HasArms() {
		cohort.Kind, cohort.Arms = domain.CompareCohortNamedArm, cohortArms(spec, variants)
		query.Mode = "arms"
		// A baseline names an arm first in a Named Arm plan.
		if req.BaselineVariant != "" {
			if _, ok := armByName(spec, req.BaselineVariant); !ok {
				return compare.BuildOutput{}, fmt.Errorf("%w: baseline arm %q not found in plan %s", domain.ErrNotFound, req.BaselineVariant, plan.ID)
			}
			query.BaselineArm, input.BaselineArm, input.BaselineSource = req.BaselineVariant, req.BaselineVariant, "query"
		}
	} else if len(groupBy) == 0 {
		cohort.Kind = domain.CompareCohortPlan
		query.Mode, query.BaselineVariant = "partitioned", req.BaselineVariant
		input.BaselineVariant = req.BaselineVariant
	} else {
		cohort.Kind, cohort.GroupBy = domain.CompareCohortSweep, groupBy
		query.Mode, query.GroupBy, query.BaselineVariant, query.BaselineValue = "grouped", groupBy, req.BaselineVariant, req.BaselineValue
		input.BaselineVariant, input.BaselineValue = req.BaselineVariant, req.BaselineValue
		if len(req.BaselineValue) > 0 {
			input.BaselineSource = "query"
		}
	}
	input.Cohort = cohort

	byID := variantsByID(variants)
	all, err := planSlotObservations(ctx, r, plan, spec, byID, cohort.CohortID)
	if err != nil {
		return compare.BuildOutput{}, err
	}
	// Ordinary plans also include current runs created by the plan that
	// are no longer bound to a slot. Keep the slot projection for reused runs.
	if len(legacy) > 0 {
		bound := make(map[string]bool, len(all))
		for _, o := range all {
			bound[o.Run.ID] = true
		}
		for _, o := range legacy {
			if !bound[o.Run.ID] {
				o.PlanID, o.CohortID = plan.ID, cohort.CohortID
				all = append(all, o)
			}
		}
	}
	build := compare.BuildRequest{Query: query, Cohorts: []compare.CohortInput{input}, PlanSpec: &spec, EmitV2: true}
	if spec.Research != nil {
		if err := newRunConfigs(s).applyAll(all); err != nil {
			return compare.BuildOutput{}, err
		}
		if build.ResearchDigest, err = domain.CanonicalDigest(spec.Research); err != nil {
			return compare.BuildOutput{}, err
		}
		if build.BaselineDriftFindings, err = s.baselineDriftFindings(ctx, exp.ID, plan.ID, saved, nil); err != nil {
			return compare.BuildOutput{}, err
		}
		verification, findings, err := armBudget(spec, build.BaselineDriftFindings)
		if err != nil {
			return compare.BuildOutput{}, err
		}
		build.PlanSpec, build.BaselineDriftFindings = &verification, findings
		// Sibling steps of the displayed step verify the same cells.
		build.VerificationObservations = all
	}
	for _, o := range all {
		if (req.StepName == "" || o.StepName == req.StepName) && currentObservation(o, byID, req.AllRevisions) {
			build.Observations = append(build.Observations, o)
		}
	}
	if selected != nil {
		*selected = build.Query
	}
	return compare.Build(build)
}

// buildExperimentComparison partitions an experiment into a general code cohort, one cohort per
// Named Arm, sweep or conflicting ordinary plan. Unaffected general reports keep cmp:v1.
// Unless req.IncludeArchived, every cohort leaves out archived variants and the arms on their code.
func (s *researchService) buildExperimentComparison(ctx context.Context, r comparisonReader, exp domain.Experiment, req transport.CompareRequest) (compare.BuildOutput, error) {
	variants, err := r.ListVariants(ctx, exp.ID, true)
	if err != nil {
		return compare.BuildOutput{}, err
	}
	baseline, err := baselineVariant(ctx, r, exp.ID, req.BaselineVariant)
	if err != nil {
		return compare.BuildOutput{}, err
	}
	if baseline.ArchivedAt != nil && !req.IncludeArchived {
		return compare.BuildOutput{}, fmt.Errorf("%w: baseline variant %q is archived; compare it with include_archived (--include-archived)",
			domain.ErrPrecondition, baseline.DisplayName())
	}
	req.BaselineVariant = baseline.Name
	byID := variantsByID(variants)
	listed := variants
	if !req.IncludeArchived {
		listed = activeVariants(variants)
	}
	excluded := func(variantID string) bool { return !req.IncludeArchived && byID[variantID].ArchivedAt != nil }
	plans, err := r.ListPlans(ctx, exp.ID)
	if err != nil {
		return compare.BuildOutput{}, err
	}
	slots, err := r.ListExperimentMatrixSlots(ctx, exp.ID, req.StepName)
	if err != nil {
		return compare.BuildOutput{}, err
	}
	runs, err := r.ListRunsFiltered(ctx, store.RunFilter{
		ExperimentID: exp.ID, Scope: domain.RunScopeMatrix, StepName: req.StepName, LatestRevisionOnly: !req.AllRevisions,
	})
	if err != nil {
		return compare.BuildOutput{}, err
	}

	// A scratch matrix slot only retains its variant key, never a formal variant ID.
	slots = slices.DeleteFunc(slots, func(slot domain.PlanSlot) bool { return slot.VariantID == "" })
	type planCohort struct {
		plan     domain.Plan
		spec     domain.PlanSpec
		input    compare.CohortInput
		observed bool
	}
	cohorts := make(map[string]*planCohort)
	ordinary := make(map[string]*planCohort)
	ignoreArgs := map[string][]string{"": exp.Config.FingerprintIgnoreArgs}
	var order []string
	for _, plan := range plans {
		saved, err := decodeSavedPlanSpec(plan)
		if err != nil {
			return compare.BuildOutput{}, err
		}
		if saved.Scratch {
			continue
		}
		spec := saved.PlanSpec
		ignoreArgs[plan.ID] = saved.Config.FingerprintIgnoreArgs
		cohort := domain.CompareCohort{CohortID: planCohortID(plan.ID), PlanID: plan.ID, PlanName: plan.Name}
		if spec.HasArms() {
			cohort.Kind, cohort.Arms = domain.CompareCohortNamedArm, cohortArms(spec, variants)
			cohort.Arms = slices.DeleteFunc(cohort.Arms, func(a domain.CompareCohortArm) bool { return excluded(a.VariantID) })
		} else if axes := sweepAxes(spec.Matrix); len(axes) > 0 {
			cohort.Kind, cohort.GroupBy = domain.CompareCohortSweep, axes
		} else {
			cohort.Kind = domain.CompareCohortPlan
		}
		pc := &planCohort{plan: plan, spec: spec}
		pc.input = compare.CohortInput{Cohort: cohort, PlanSpec: &pc.spec}
		if cohort.Kind == domain.CompareCohortPlan {
			pc.input.BaselineVariant = req.BaselineVariant
			ordinary[plan.ID] = pc
		} else {
			cohorts[plan.ID] = pc
		}
		order = append(order, plan.ID)
	}

	// Classify by current slot ownership, including a run reused from another
	// plan. A split moves all slots of each participating plan together.
	owners := map[string][]string{}
	for _, slot := range slots {
		if ordinary[slot.PlanID] != nil {
			owners[slot.CurrentRunID] = append(owners[slot.CurrentRunID], slot.PlanID)
		}
	}
	candidates := legacyObservations(listed, runs, "", false, req.AllRevisions)
	candidates = slices.DeleteFunc(candidates, func(o compare.Observation) bool {
		return o.Run.Status != domain.RunStatusSucceeded || (cohorts[o.Run.CreatedByPlanID] != nil && len(owners[o.Run.ID]) == 0)
	})
	conflicts, limits, err := generalConflicts(ctx, r, candidates, ignoreArgs, owners)
	if err != nil {
		return compare.BuildOutput{}, err
	}
	for id := range conflicts {
		for _, owner := range owners[id] {
			cohorts[owner] = ordinary[owner]
		}
	}
	runsByID := make(map[string]domain.Run, len(runs))
	for _, run := range runs {
		runsByID[run.ID] = run
	}
	adoptedByGeneral := make(map[string]bool)
	missing := make(map[string]bool)
	for _, slot := range slots {
		if cohorts[slot.PlanID] == nil {
			adoptedByGeneral[slot.CurrentRunID] = true
		} else if _, ok := runsByID[slot.CurrentRunID]; !ok {
			missing[slot.CurrentRunID] = true
		}
	}
	if len(missing) > 0 {
		fetched, err := r.GetRunsByIDs(ctx, slices.Sorted(maps.Keys(missing)))
		if err != nil {
			return compare.BuildOutput{}, err
		}
		maps.Copy(runsByID, fetched)
	}
	var observations []compare.Observation
	for _, slot := range slots {
		pc := cohorts[slot.PlanID]
		if pc == nil {
			continue
		}
		o, err := slotObservation(pc.plan, pc.spec, slot, runsByID, byID, pc.input.Cohort.CohortID)
		if err != nil {
			return compare.BuildOutput{}, err
		}
		if currentObservation(o, byID, req.AllRevisions) && !excluded(o.VariantID) {
			observations = append(observations, o)
			pc.observed = true
		}
	}

	// A run enters the general cohort unless only partitioned plans own it.
	generalRuns := slices.DeleteFunc(slices.Clone(runs), func(run domain.Run) bool {
		return cohorts[run.CreatedByPlanID] != nil && !adoptedByGeneral[run.ID]
	})
	query := domain.CompareQuery{Experiment: exp.Name, BaselineVariant: req.BaselineVariant, StepName: req.StepName,
		AllRevisions: req.AllRevisions, IncludeArchived: req.IncludeArchived}
	general := legacyObservations(listed, generalRuns, "", false, req.AllRevisions)
	if len(observations) == 0 && !needsStatusV2(general) {
		return compare.Build(compare.BuildRequest{Query: query, Observations: general, Limitations: limits})
	}
	query.Mode = "partitioned"
	var inputs []compare.CohortInput
	if len(general) > 0 {
		for i := range general {
			general[i].CohortID = compareGeneralCohortID
		}
		input := compare.CohortInput{Cohort: domain.CompareCohort{CohortID: compareGeneralCohortID, Kind: domain.CompareCohortGeneral}, BaselineVariant: req.BaselineVariant}
		if req.BaselineVariant != "" {
			input.BaselineSource = "query"
		}
		inputs = append(inputs, input)
		observations = append(general, observations...)
	}
	for _, id := range order {
		if pc := cohorts[id]; pc != nil && pc.observed {
			inputs = append(inputs, pc.input)
		}
	}
	return compare.Build(compare.BuildRequest{Query: query, Cohorts: inputs, Observations: observations, Limitations: limits, EmitV2: true})
}

// generalConflicts compares execution conditions within a variant revision
// and step. Artifact bytes are comparable only inside one matrix cell.
func generalConflicts(ctx context.Context, r comparisonReader, observations []compare.Observation, ignore, owners map[string][]string) (map[string]bool, []domain.CompareLimitation, error) {
	type row struct {
		variant, step string
		revision      int
	}
	rows := map[row][]compare.Observation{}
	var ids []string
	for _, o := range observations {
		key := row{o.VariantID, o.StepName, o.Revision}
		rows[key] = append(rows[key], o)
	}
	for _, group := range rows {
		if len(group) > 1 {
			for _, o := range group {
				ids = append(ids, o.Run.ID)
			}
		}
	}
	if len(ids) == 0 {
		return nil, nil, nil
	}
	deps, err := r.ListRunDepsByRunIDs(ctx, ids)
	if err != nil {
		return nil, nil, err
	}
	producers := map[string]bool{}
	for _, edges := range deps {
		for _, d := range edges {
			if d.ArtifactSHA256 != "" {
				producers[d.DependsOnRunID] = true
			}
		}
	}
	upstream, err := r.GetRunsByIDs(ctx, slices.Sorted(maps.Keys(producers)))
	if err != nil {
		return nil, nil, err
	}
	// The ledger stores argv before Worker expansion. Never infer an axis by
	// replacing literal integers, even when they happen to equal the seed.
	type condition struct {
		Command     []string
		GPUs        int
		Tree, Alias string
	}
	encode := func(v any) string {
		data, _ := domain.CanonicalJSON(v) // Only strings, counts and slices thereof.
		return string(data)
	}
	keyFor := func(run domain.Run, ignoreArgs []string) (string, error) {
		command := func(x domain.Run) []string {
			return domain.FingerprintCommand(x.Command, ignoreArgs)
		}
		var inputs []string
		for _, d := range deps[run.ID] {
			if d.ArtifactSHA256 == "" {
				continue
			}
			producer, ok := upstream[d.DependsOnRunID]
			if !ok {
				return "", fmt.Errorf("%w: upstream run %q", domain.ErrNotFound, d.DependsOnRunID)
			}
			if producer.Status == domain.RunStatusSucceeded {
				inputs = append(inputs, encode(condition{command(producer), len(producer.GPUIDs), producer.CodeTreeHash, d.Alias}))
			}
		}
		slices.Sort(inputs)
		return encode(struct {
			Command   []string
			GPUs      int
			Producers []string
		}{command(run), len(run.GPUIDs), inputs}), nil
	}
	conflicts := map[string]bool{}
	var limits []domain.CompareLimitation
	for _, group := range rows {
		if len(group) < 2 {
			continue
		}
		// A saved ignore policy can change between submissions. Compare all
		// consumers and their producers under one policy for this row.
		names := map[string]bool{}
		include := func(planID string) {
			for _, name := range ignore[planID] {
				names[name] = true
			}
		}
		for _, o := range group {
			include(o.Run.CreatedByPlanID)
			for _, planID := range owners[o.Run.ID] {
				include(planID)
			}
			for _, dep := range deps[o.Run.ID] {
				if producer, ok := upstream[dep.DependsOnRunID]; ok && dep.ArtifactSHA256 != "" && producer.Status == domain.RunStatusSucceeded {
					include(producer.CreatedByPlanID)
				}
			}
		}
		ignoreArgs := slices.Sorted(maps.Keys(names))
		conditions := map[string][]string{}
		rawByKey := map[string]string{}
		ignored := map[string]bool{}
		cells := map[string]map[string][]string{}
		for _, o := range group {
			id := o.Run.ID
			key, err := keyFor(o.Run, ignoreArgs)
			if err != nil {
				return nil, nil, err
			}
			raw, err := keyFor(o.Run, nil)
			if err != nil {
				return nil, nil, err
			}
			if prev, ok := rawByKey[key]; ok && prev != raw {
				ignored[key] = true
			}
			rawByKey[key] = raw
			conditions[key] = append(conditions[key], id)
			_, cell := domain.ResidualMatrixVars(o.MatrixVars, nil)
			if cells[cell] == nil {
				cells[cell] = map[string][]string{}
			}
			content := encode(upstreamInputs(deps[id]))
			cells[cell][content] = append(cells[cell][content], id)
		}
		mark := func(buckets map[string][]string) {
			if len(buckets) > 1 {
				for _, ids := range buckets {
					for _, id := range ids {
						conflicts[id] = true
					}
				}
			}
		}
		mark(conditions)
		for _, bucket := range cells {
			mark(bucket)
		}
		for key := range ignored {
			ids := conditions[key]
			slices.Sort(ids)
			limits = append(limits, domain.CompareLimitation{Kind: domain.LimitationIgnoredArgsDiffer, VariantName: group[0].VariantName, StepName: group[0].StepName, RunIDs: ids, Message: "Commands differ in arguments excluded by ignore_args."})
		}
	}
	slices.SortFunc(limits, func(a, b domain.CompareLimitation) int { return slices.Compare(a.RunIDs, b.RunIDs) })
	return conflicts, limits, nil
}

const compareGeneralCohortID = "general"

func planCohortID(planID string) string { return "plan:" + planID }

// sweepAxes returns the sorted non-seed matrix axes that vary across more than one value.
func sweepAxes(matrix map[string][]any) []string {
	var axes []string
	for axis, vals := range matrix {
		if axis != "seed" && len(vals) > 1 {
			axes = append(axes, axis)
		}
	}
	slices.Sort(axes)
	return axes
}

// planGroupBy normalizes the group axes of a plan comparison and checks its baseline value.
func planGroupBy(spec domain.PlanSpec, axes []string, baselineValue map[string]any) ([]string, error) {
	groupBy, err := domain.NormalizeGroupBy(axes)
	if err != nil || len(groupBy) == 0 {
		return nil, err
	}
	for _, axis := range groupBy {
		if _, ok := spec.Matrix[axis]; !ok {
			return nil, fmt.Errorf("%w: group_by axis %q is not a matrix axis of the plan", domain.ErrInvalidArgument, axis)
		}
	}
	if spec.HasArms() {
		return nil, fmt.Errorf("%w: a Named Arm plan cannot be compared with group_by", domain.ErrInvalidArgument)
	}
	if len(baselineValue) == 0 {
		return groupBy, nil
	}
	if len(baselineValue) != len(groupBy) {
		return nil, fmt.Errorf("%w: baseline_value must set exactly the group_by axes %v", domain.ErrInvalidArgument, groupBy)
	}
	for _, axis := range groupBy {
		value, ok := baselineValue[axis]
		if !ok {
			return nil, fmt.Errorf("%w: baseline_value must set exactly the group_by axes %v", domain.ErrInvalidArgument, groupBy)
		}
		want, err := canonicalValueKey(value)
		if err != nil {
			return nil, fmt.Errorf("%w: baseline_value %q: %v", domain.ErrInvalidArgument, axis, err)
		}
		if !slices.ContainsFunc(spec.Matrix[axis], func(declared any) bool {
			key, err := canonicalValueKey(declared)
			return err == nil && key == want
		}) {
			return nil, fmt.Errorf("%w: baseline_value %s=%s is not a declared value of the axis", domain.ErrInvalidArgument, axis, want)
		}
	}
	return groupBy, nil
}

// canonicalValueKey spells equal JSON numbers the same, so 0.001 matches 1e-3 and 1 matches 1.0.
func canonicalValueKey(v any) (string, error) {
	data, err := domain.CanonicalJSON(v)
	if err != nil {
		return "", err
	}
	var decoded map[string]any
	if err := domain.UnmarshalJSONNumbers([]byte(`{"v":`+string(data)+`}`), &decoded); err != nil {
		return "", err
	}
	data, err = domain.CanonicalJSON(decoded["v"])
	return string(data), err
}

func activeVariants(variants []domain.Variant) []domain.Variant {
	return slices.DeleteFunc(slices.Clone(variants), func(v domain.Variant) bool { return v.ArchivedAt != nil })
}

func variantsByID(variants []domain.Variant) map[string]domain.Variant {
	byID := make(map[string]domain.Variant, len(variants))
	for _, v := range variants {
		byID[v.ID] = v
	}
	return byID
}

// baselineVariant resolves a baseline by its current or an earlier name. Evidence names it by its initial name.
func baselineVariant(ctx context.Context, r comparisonReader, experimentID, name string) (domain.Variant, error) {
	if name == "" {
		return domain.Variant{}, nil
	}
	v, err := r.GetVariantByName(ctx, experimentID, name)
	if errors.Is(err, domain.ErrNotFound) {
		return v, fmt.Errorf("%w: baseline variant %q not found", domain.ErrNotFound, name)
	}
	return v, err
}

// cohortArms describes the arms of a Named Arm plan in spec order.
func cohortArms(spec domain.PlanSpec, variants []domain.Variant) []domain.CompareCohortArm {
	arms := make([]domain.CompareCohortArm, 0, len(spec.Arms))
	for _, arm := range spec.Arms {
		a := domain.CompareCohortArm{Name: arm.Name, VariantName: arm.Code, Vars: arm.Vars, ExtraArgs: arm.ExtraArgs}
		if i := slices.IndexFunc(variants, func(v domain.Variant) bool { return v.Name == arm.Code }); i >= 0 {
			a.VariantID = variants[i].ID
		}
		arms = append(arms, a)
	}
	return arms
}

// legacyObservations selects runs as the cmp:v1 comparison does: runs of a listed variant with a
// revision, of its latest revision unless allRevisions, or in a plan of the latest code tree.
func legacyObservations(variants []domain.Variant, runs []domain.Run, cohortID string, planScoped, allRevisions bool) []compare.Observation {
	byID := variantsByID(variants)
	var out []compare.Observation
	for _, run := range runs {
		variant, found := byID[run.VariantID]
		if run.VariantID == "" || run.VariantRevision == nil || !found {
			continue
		}
		revision := *run.VariantRevision
		if !allRevisions && revision != variant.Revision &&
			!(planScoped && run.CodeTreeHash != "" && run.CodeTreeHash == variant.CodeTreeHash) {
			continue
		}
		out = append(out, compare.Observation{
			StepName: run.StepName, CohortID: cohortID, MatrixVars: run.MatrixVars, VariantID: variant.ID, VariantName: variant.Name,
			Revision: revision, LatestRevision: variant.Revision, SnapshotCommit: variant.SnapshotCommit, CodeTreeHash: variant.CodeTreeHash, Run: run,
		})
	}
	return out
}

// currentObservation applies the plan comparison revision rule: the latest revision of the
// slot's variant, or a run of its latest code tree, unless allRevisions.
func currentObservation(o compare.Observation, variants map[string]domain.Variant, allRevisions bool) bool {
	variant, found := variants[o.VariantID]
	if !found || o.Run.VariantRevision == nil {
		return false
	}
	return allRevisions || *o.Run.VariantRevision == variant.Revision ||
		(o.Run.CodeTreeHash != "" && o.Run.CodeTreeHash == variant.CodeTreeHash)
}

// planSlotObservations projects each matrix slot of the plan that has a run, loading the runs in one batch.
func planSlotObservations(ctx context.Context, r comparisonReader, plan domain.Plan, spec domain.PlanSpec, variants map[string]domain.Variant, cohortID string) ([]compare.Observation, error) {
	slots, err := r.ListPlanSlots(ctx, plan.ID)
	if err != nil {
		return nil, err
	}
	slots = slices.DeleteFunc(slots, func(s domain.PlanSlot) bool { return s.Scope != domain.PlanSlotScopeMatrix || s.CurrentRunID == "" })
	var ids []string
	seen := make(map[string]bool, len(slots))
	for _, slot := range slots {
		if !seen[slot.CurrentRunID] {
			seen[slot.CurrentRunID] = true
			ids = append(ids, slot.CurrentRunID)
		}
	}
	if len(ids) == 0 {
		return nil, nil
	}
	runs, err := r.GetRunsByIDs(ctx, ids)
	if err != nil {
		return nil, err
	}
	out := make([]compare.Observation, 0, len(slots))
	for _, slot := range slots {
		o, err := slotObservation(plan, spec, slot, runs, variants, cohortID)
		if err != nil {
			return nil, err
		}
		out = append(out, o)
	}
	return out, nil
}

// slotObservation projects one matrix slot with the pure matrix coordinates of its MatrixKey.
// Two slots that share a run give two observations.
func slotObservation(plan domain.Plan, spec domain.PlanSpec, slot domain.PlanSlot, runs map[string]domain.Run, variants map[string]domain.Variant, cohortID string) (compare.Observation, error) {
	run, ok := runs[slot.CurrentRunID]
	if !ok {
		return compare.Observation{}, fmt.Errorf("%w: run %q of plan slot %s", domain.ErrNotFound, slot.CurrentRunID, slot.ID)
	}
	if run.ExperimentID != plan.ExperimentID || run.StepName != slot.StepName || run.VariantID != slot.VariantID {
		return compare.Observation{}, fmt.Errorf("%w: run %s does not match the experiment, step, or variant of plan slot %s", domain.ErrConflict, run.ID, slot.ID)
	}
	matrix, err := decodeMatrixKeyNumbers(slot.MatrixKey)
	if err != nil {
		return compare.Observation{}, fmt.Errorf("plan slot %s matrix key: %w", slot.ID, err)
	}
	o := compare.Observation{
		PlanID: plan.ID, SlotID: slot.ID, StepName: slot.StepName, CohortID: cohortID,
		MatrixVars: matrix, VariantID: slot.VariantID, Run: run,
	}
	if spec.HasArms() {
		arm, err := slotArm(spec, slot)
		if err != nil {
			return compare.Observation{}, err
		}
		o.ArmName, o.ArmVars = arm.Name, arm.Vars
	}
	if v, ok := variants[slot.VariantID]; ok {
		o.VariantName, o.LatestRevision, o.SnapshotCommit, o.CodeTreeHash = v.Name, v.Revision, v.SnapshotCommit, v.CodeTreeHash
	}
	if run.VariantRevision != nil {
		o.Revision = *run.VariantRevision
	}
	return o, nil
}

// runConfigs reads each run's resolved_config.json once.
type runConfigs struct {
	service *researchService
	byRun   map[string]runConfig
}

type runConfig struct {
	state, digest string
	config        map[string]any
}

func newRunConfigs(s *researchService) *runConfigs {
	return &runConfigs{service: s, byRun: make(map[string]runConfig)}
}

// applyAll sets the config state of each succeeded current matrix run.
func (c *runConfigs) applyAll(observations []compare.Observation) error {
	for i := range observations {
		o := &observations[i]
		run := o.Run
		if run.Scope != domain.RunScopeMatrix || run.SupersededBy != "" || run.Status != domain.RunStatusSucceeded {
			o.ConfigState = "not_requested"
			continue
		}
		rc, ok := c.byRun[run.ID]
		if inputs := c.service.inputs; inputs != nil {
			if err := inputs.failures[run.ID]; err != nil {
				return err
			}
			rc, ok = inputs.configs[run.ID]
			if !ok {
				inputs.pending = append(inputs.pending, run.ID)
				continue
			}
		}
		if !ok {
			var err error
			if rc, err = c.service.readRunConfig(run.ID); err != nil {
				return err
			}
			c.byRun[run.ID] = rc
		}
		o.ConfigState, o.ConfigDigest, o.ObservedConfig = rc.state, rc.digest, rc.config
	}
	if inputs := c.service.inputs; inputs != nil && len(inputs.pending) > 0 {
		return errConclusionInputs
	}
	return nil
}

func (s *researchService) readRunConfig(runID string) (runConfig, error) {
	data, err := readRunJSON(s.home, runID, "resolved_config.json")
	if errors.Is(err, errRunJSONTooLarge) {
		slog.Warn("ignoring resolved_config.json", "run", runID, "error", err)
		return runConfig{state: "invalid"}, nil
	}
	if errors.Is(err, fs.ErrNotExist) {
		return runConfig{state: "missing"}, nil
	}
	if err != nil {
		return runConfig{}, err
	}
	var config map[string]any
	if err := domain.UnmarshalJSONNumbers(data, &config); err != nil || config == nil {
		sum := sha256.Sum256(data)
		return runConfig{state: "invalid", digest: hex.EncodeToString(sum[:])}, nil
	}
	digest, err := domain.CanonicalDigest(config)
	if err != nil {
		return runConfig{}, fmt.Errorf("run %s resolved_config.json: %w", runID, err)
	}
	return runConfig{state: "reported", digest: digest, config: config}, nil
}

func (s *researchService) lookupEvidence(ctx context.Context, experimentID, evidenceID string) (domain.CompareEvidence, bool) {
	if evidenceID == "" {
		return domain.CompareEvidence{}, false
	}
	if ev, ok := s.evidence.get(evidenceID); ok {
		return ev, true
	}
	if rec, found, err := s.store.FindConclusionByEvidenceID(ctx, experimentID, evidenceID); err == nil && found && rec.Evidence != nil {
		if rec.EvidenceID == evidenceID {
			return *rec.Evidence, true
		}
		for _, ev := range rec.MoreEvidence {
			if ev.EvidenceID == evidenceID {
				// Secondary cmp:v1 snapshots store frozen interpretation and verification for
				// handover display; strip them here so DiffEvidence matches live v1 snapshots.
				if ev.Version < 2 {
					ev.Interpretation = nil
					ev.DesignVerification = nil
				}
				return ev, true
			}
		}
	}
	return domain.CompareEvidence{}, false
}
