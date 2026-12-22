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
	out, err := s.buildComparison(ctx, s.store, exp, req, false)
	if err != nil {
		return domain.CompareReport{}, err
	}
	s.evidence.put(*out.Evidence)
	report := *out.Report
	report.CurrentNames, err = reportCurrentNames(ctx, s.store, exp, report)
	return report, err
}

// buildComparison is the one comparison pipeline of compare and conclude. With verify, a
// cmp:v1 plan comparison also verifies the plan design over all of its slots.
func (s *researchService) buildComparison(ctx context.Context, r comparisonReader, exp domain.Experiment, req transport.CompareRequest, verify bool) (compare.BuildOutput, error) {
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
		return s.buildLegacyPlanComparison(ctx, r, exp, plan, saved, variants, req, verify)
	}
	return s.buildPlanComparison(ctx, r, exp, plan, saved, variants, req, groupBy)
}

// buildLegacyPlanComparison keeps the cmp:v1 comparison of a plan with variants and no group axes.
// Archived variants stay, because the plan names them.
func (s *researchService) buildLegacyPlanComparison(ctx context.Context, r comparisonReader, exp domain.Experiment, plan domain.Plan, saved domain.SavedPlanSpec,
	variants []domain.Variant, req transport.CompareRequest, verify bool) (compare.BuildOutput, error) {
	runs, err := r.ListRunsFiltered(ctx, store.RunFilter{
		ExperimentID: exp.ID, PlanID: plan.ID, Scope: domain.RunScopeMatrix, StepName: req.StepName,
	})
	if err != nil {
		return compare.BuildOutput{}, err
	}
	spec := saved.PlanSpec
	observations := legacyObservations(variants, runs, "", true, req.AllRevisions)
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
	return compare.Build(build)
}

// buildPlanComparison builds the cmp:v2 comparison of a Named Arm plan or a grouped sweep plan.
func (s *researchService) buildPlanComparison(ctx context.Context, r comparisonReader, exp domain.Experiment, plan domain.Plan, saved domain.SavedPlanSpec,
	variants []domain.Variant, req transport.CompareRequest, groupBy []string) (compare.BuildOutput, error) {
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
		// Sibling steps of the displayed step verify the same cells.
		build.VerificationObservations = all
	}
	for _, o := range all {
		if (req.StepName == "" || o.StepName == req.StepName) && currentObservation(o, byID, req.AllRevisions) {
			build.Observations = append(build.Observations, o)
		}
	}
	return compare.Build(build)
}

// buildExperimentComparison partitions an experiment into a general code cohort, one cohort per
// Named Arm plan, and one per sweep plan. With only general observations it keeps cmp:v1.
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

	type planCohort struct {
		plan     domain.Plan
		spec     domain.PlanSpec
		input    compare.CohortInput
		observed bool
	}
	cohorts := make(map[string]*planCohort)
	var order []string
	for _, plan := range plans {
		saved, err := decodeSavedPlanSpec(plan)
		if err != nil {
			return compare.BuildOutput{}, err
		}
		spec := saved.PlanSpec
		cohort := domain.CompareCohort{CohortID: planCohortID(plan.ID), PlanID: plan.ID, PlanName: plan.Name}
		if spec.HasArms() {
			cohort.Kind, cohort.Arms = domain.CompareCohortNamedArm, cohortArms(spec, variants)
			cohort.Arms = slices.DeleteFunc(cohort.Arms, func(a domain.CompareCohortArm) bool { return excluded(a.VariantID) })
		} else if axes := sweepAxes(spec.Matrix); len(axes) > 0 {
			cohort.Kind, cohort.GroupBy = domain.CompareCohortSweep, axes
		} else {
			continue
		}
		pc := &planCohort{plan: plan, spec: spec}
		pc.input = compare.CohortInput{Cohort: cohort, PlanSpec: &pc.spec}
		cohorts[plan.ID] = pc
		order = append(order, plan.ID)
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

	// A run enters the general cohort unless only Named Arm or sweep plans own it.
	generalRuns := slices.DeleteFunc(slices.Clone(runs), func(run domain.Run) bool {
		return cohorts[run.CreatedByPlanID] != nil && !adoptedByGeneral[run.ID]
	})
	query := domain.CompareQuery{Experiment: exp.Name, BaselineVariant: req.BaselineVariant, StepName: req.StepName,
		AllRevisions: req.AllRevisions, IncludeArchived: req.IncludeArchived}
	if len(observations) == 0 {
		return compare.Build(compare.BuildRequest{Query: query, Observations: legacyObservations(listed, generalRuns, "", false, req.AllRevisions)})
	}
	query.Mode = "partitioned"
	var inputs []compare.CohortInput
	if general := legacyObservations(listed, generalRuns, compareGeneralCohortID, false, req.AllRevisions); len(general) > 0 {
		input := compare.CohortInput{Cohort: domain.CompareCohort{CohortID: compareGeneralCohortID, Kind: domain.CompareCohortGeneral}, BaselineVariant: req.BaselineVariant}
		if req.BaselineVariant != "" {
			input.BaselineSource = "query"
		}
		inputs = append(inputs, input)
		observations = append(general, observations...)
	}
	for _, id := range order {
		if pc := cohorts[id]; pc.observed {
			inputs = append(inputs, pc.input)
		}
	}
	return compare.Build(compare.BuildRequest{Query: query, Cohorts: inputs, Observations: observations, EmitV2: true})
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
		if !ok {
			var err error
			if rc, err = c.service.readRunConfig(run.ID); err != nil {
				return err
			}
			c.byRun[run.ID] = rc
		}
		o.ConfigState, o.ConfigDigest, o.ObservedConfig = rc.state, rc.digest, rc.config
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
		return *rec.Evidence, true
	}
	return domain.CompareEvidence{}, false
}
