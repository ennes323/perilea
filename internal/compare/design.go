package compare

import (
	"cmp"
	"encoding/json"
	"fmt"
	"maps"
	"math/big"
	"reflect"
	"slices"
	"strings"

	"github.com/ennes323/perilea/internal/domain"
)

func requiredMetricNames(r *domain.PlanResearchSpec) []string {
	names := slices.Clone(r.RequiredMetrics)
	if r.PrimaryMetric != "" {
		names = append(names, r.PrimaryMetric)
	}
	slices.Sort(names)
	return slices.Compact(names)
}

func scalar(v any) bool {
	switch reflect.ValueOf(v).Kind() {
	case reflect.Invalid, reflect.Map, reflect.Slice, reflect.Array:
		return false
	}
	return true
}

func designValue(v any) string {
	// Plan values are validated JSON and observations come from the JSON decoder.
	b, _ := domain.CanonicalJSON(v)
	return string(b)
}

func canonicalEqual(a, b any) bool { return designValue(a) == designValue(b) }

// VerifyPlanPreSubmit checks declared intent without blocking plan execution.
func VerifyPlanPreSubmit(spec domain.PlanSpec, baselineDrifts []domain.BriefCodeDrift) *domain.PlanDesignVerification {
	r := spec.Research
	if r == nil {
		return nil
	}
	drifts := slices.Clone(baselineDrifts)
	slices.SortFunc(drifts, func(a, b domain.BriefCodeDrift) int {
		return cmp.Or(cmp.Compare(a.JudgedRevision, b.JudgedRevision), cmp.Compare(a.CurrentRevision, b.CurrentRevision), cmp.Compare(a.DiffStat, b.DiffStat))
	})
	var findings []domain.DesignFinding
	for _, d := range drifts {
		if d.VariantName == r.Baseline && d.Changed {
			findings = append(findings, domain.DesignFinding{Kind: domain.DesignFindingBaselineDrifted, VariantName: r.Baseline, Expected: fmt.Sprintf("r%d", d.JudgedRevision), Observed: fmt.Sprintf("r%d", d.CurrentRevision), Message: strings.TrimSpace(fmt.Sprintf("baseline %s changed from r%d to r%d %s", r.Baseline, d.JudgedRevision, d.CurrentRevision, d.DiffStat))})
		}
	}
	return preSubmit(spec, findings)
}

// planCandidates names the plan's comparison candidates: its arms, else its variants.
func planCandidates(spec domain.PlanSpec) []string {
	if spec.HasArms() {
		names := make([]string, 0, len(spec.Arms))
		for _, arm := range spec.Arms {
			names = append(names, arm.Name)
		}
		return names
	}
	return spec.Variants
}

func planArm(spec domain.PlanSpec, name string) *domain.PlanArmSpec {
	for i := range spec.Arms {
		if spec.Arms[i].Name == name {
			return &spec.Arms[i]
		}
	}
	return nil
}

// preSubmit checks the plan against its research. driftFindings are baseline drift findings.
func preSubmit(spec domain.PlanSpec, driftFindings []domain.DesignFinding) *domain.PlanDesignVerification {
	r := spec.Research
	v := &domain.PlanDesignVerification{
		Phase: "pre_submit", Status: domain.DesignVerificationPending, Hypothesis: r.Hypothesis,
		Baseline: r.Baseline, PrimaryMetric: r.PrimaryMetric, RequiredMetrics: requiredMetricNames(r),
		FollowsJudgmentID: r.FollowsJudgmentID, SideEffectMetrics: slices.Clone(r.SideEffectMetrics),
	}
	add := func(f domain.DesignFinding) {
		f.Phase = v.Phase
		v.Findings = append(v.Findings, f)
		if f.Kind != domain.DesignFindingAcceptanceNoCandidates {
			v.Status = domain.DesignVerificationMismatch
		}
	}
	candidates := planCandidates(spec)
	if budget := r.ResourceBudget; budget != nil {
		// Historical and standalone design checks may predate admission limits.
		cells := big.NewInt(int64(len(candidates)))
		for _, axis := range spec.Matrix {
			cells.Mul(cells, big.NewInt(int64(len(axis))))
		}
		total, gpu := new(big.Int), new(big.Int)
		one := big.NewInt(1)
		for _, step := range spec.Steps {
			slots := one
			if step.EffectiveScope() == domain.PlanSlotScopeMatrix {
				slots = cells
			}
			total.Add(total, slots)
			if step.GPUs > 0 {
				gpu.Add(gpu, slots)
			}
		}
		for _, limit := range []struct {
			key     string
			count   *big.Int
			maximum int
		}{{"max_runs", total, budget.MaxRuns}, {"max_gpu_runs", gpu, budget.MaxGPURuns}} {
			if limit.maximum > 0 && limit.count.Cmp(big.NewInt(int64(limit.maximum))) > 0 {
				add(domain.DesignFinding{Kind: domain.DesignFindingResourceBudgetExceeded, Key: limit.key,
					Expected: fmt.Sprint(limit.maximum), Observed: fmt.Sprint(limit.count),
					Message: fmt.Sprintf("plan requires %d slots exceeding %s of %d", limit.count, limit.key, limit.maximum)})
			}
		}
	}
	changedKeys := maps.Clone(r.ChangedVars)
	if changedKeys == nil {
		changedKeys = map[string]any{}
	}
	for _, vars := range r.ChangedVarsByArm {
		for k := range vars {
			if _, ok := changedKeys[k]; !ok {
				changedKeys[k] = nil
			}
		}
	}
	for _, k := range slices.Sorted(maps.Keys(changedKeys)) {
		if _, ok := r.ControlledVars[k]; ok {
			add(domain.DesignFinding{Kind: domain.DesignFindingVarConflict, Key: k, Message: fmt.Sprintf("%q is both changed and controlled", k)})
		}
	}
	baselineKnown := slices.Contains(candidates, r.Baseline) ||
		slices.ContainsFunc(spec.Arms, func(a domain.PlanArmSpec) bool { return a.Code == r.Baseline })
	if r.Baseline != "" && !baselineKnown {
		add(domain.DesignFinding{Kind: domain.DesignFindingBaselineMissing, VariantName: r.Baseline, Message: fmt.Sprintf("baseline %q is absent from plan variants", r.Baseline)})
	}
	for _, f := range driftFindings {
		add(f)
	}
	if r.PrimaryStep != "" && !slices.ContainsFunc(spec.Steps, func(s domain.PlanStepSpec) bool { return s.Name == r.PrimaryStep }) {
		add(domain.DesignFinding{Kind: domain.DesignFindingUnknownPrimaryStep, StepName: r.PrimaryStep, Message: fmt.Sprintf("unknown primary step %q", r.PrimaryStep)})
	}
	for _, name := range slices.Sorted(maps.Keys(r.ChangedVarsByArm)) {
		if !slices.Contains(candidates, name) {
			f := domain.DesignFinding{Kind: domain.DesignFindingUnknownChangedVarsCandidate, Message: fmt.Sprintf("changed_vars_by_arm names %q, which the plan does not declare", name)}
			if spec.HasArms() {
				f.ArmName = name
			} else {
				f.VariantName = name
			}
			add(f)
		}
	}
	wired := map[string]bool{}
	for _, s := range spec.Steps {
		if s.EffectiveScope() != domain.PlanSlotScopeMatrix {
			continue
		}
		commands := [][]string{s.Command}
		for _, arm := range spec.Arms {
			commands = append(commands, arm.ExtraArgs[s.Name])
		}
		for _, command := range commands {
			for _, key := range domain.ExtractCommandPlaceholders(command) {
				wired[key] = true
			}
		}
	}
	armValues := func(k string) []any {
		var values []any
		for _, arm := range spec.Arms {
			if value, ok := arm.Vars[k]; ok {
				values = append(values, value)
			}
		}
		return values
	}
	unwired := map[string]bool{}
	checkWired := func(k string) {
		_, inMatrix := spec.Matrix[k]
		if (inMatrix || len(armValues(k)) > 0) && !wired[k] && !unwired[k] {
			unwired[k] = true
			add(domain.DesignFinding{Kind: domain.DesignFindingIntendedChangeUnwired, Key: k, Message: fmt.Sprintf("no matrix command references {%s}", k)})
		}
	}
	for _, k := range slices.Sorted(maps.Keys(r.ChangedVars)) {
		checkWired(k)
		axis, inMatrix := spec.Matrix[k]
		if !inMatrix {
			continue
		}
		want := r.ChangedVars[k]
		if scalar(want) && !slices.ContainsFunc(axis, func(x any) bool { return canonicalEqual(x, want) }) {
			add(domain.DesignFinding{Kind: domain.DesignFindingIntendedChangeMissing, Key: k, Expected: designValue(want), Observed: designValue(axis), Message: fmt.Sprintf("matrix axis %q excludes %s", k, designValue(want))})
		}
	}
	for _, name := range slices.Sorted(maps.Keys(r.ChangedVarsByArm)) {
		arm := planArm(spec, name)
		for _, k := range slices.Sorted(maps.Keys(r.ChangedVarsByArm[name])) {
			checkWired(k)
			want := r.ChangedVarsByArm[name][k]
			f := domain.DesignFinding{Kind: domain.DesignFindingIntendedChangeMissing, Key: k, Expected: designValue(want)}
			if arm != nil {
				f.ArmName = name
			} else {
				f.VariantName = name
			}
			if arm != nil {
				if got, ok := arm.Vars[k]; ok {
					if !canonicalEqual(got, want) {
						f.Observed, f.Message = designValue(got), fmt.Sprintf("arm %q sets %q to %s, expected %s", name, k, designValue(got), designValue(want))
						add(f)
					}
					continue
				}
			}
			if axis, inMatrix := spec.Matrix[k]; inMatrix && scalar(want) && !slices.ContainsFunc(axis, func(x any) bool { return canonicalEqual(x, want) }) {
				f.Observed, f.Message = designValue(axis), fmt.Sprintf("matrix axis %q excludes %s for %q", k, designValue(want), name)
				add(f)
			}
		}
	}
	for _, k := range slices.Sorted(maps.Keys(r.ControlledVars)) {
		axis, want := spec.Matrix[k], r.ControlledVars[k]
		if len(axis) > 1 {
			add(domain.DesignFinding{Kind: domain.DesignFindingControlledVarVaried, Key: k, Observed: designValue(axis), Message: fmt.Sprintf("controlled variable %q varies across matrix cells", k)})
		} else if len(axis) == 1 && want != nil && !canonicalEqual(axis[0], want) {
			add(domain.DesignFinding{Kind: domain.DesignFindingControlledVarChanged, Key: k, Expected: designValue(want), Observed: designValue(axis[0]), Message: fmt.Sprintf("controlled axis %q is %s, expected %s", k, designValue(axis[0]), designValue(want))})
		}
		distinct := map[string]bool{}
		for _, value := range armValues(k) {
			distinct[designValue(value)] = true
		}
		if len(distinct) > 1 {
			observed := strings.Join(slices.Sorted(maps.Keys(distinct)), ", ")
			add(domain.DesignFinding{Kind: domain.DesignFindingControlledVarVaried, Key: k, Observed: observed, Message: fmt.Sprintf("controlled variable %q varies across arms (%s)", k, observed)})
			continue
		}
		for _, arm := range spec.Arms {
			if got, ok := arm.Vars[k]; ok && want != nil && !canonicalEqual(got, want) {
				add(domain.DesignFinding{Kind: domain.DesignFindingControlledVarChanged, ArmName: arm.Name, Key: k, Expected: designValue(want), Observed: designValue(got), Message: fmt.Sprintf("arm %q sets controlled variable %q to %s, expected %s", arm.Name, k, designValue(got), designValue(want))})
			}
		}
	}
	if r.Baseline != "" && slices.ContainsFunc(r.AcceptanceCriteria, func(c domain.PlanAcceptanceCriterion) bool { return c.AgainstBaseline }) &&
		len(candidates) > 0 && !slices.ContainsFunc(candidates, func(name string) bool { return name != r.Baseline }) {
		add(domain.DesignFinding{Kind: domain.DesignFindingAcceptanceNoCandidates, VariantName: r.Baseline, Message: fmt.Sprintf("baseline %q is the only candidate, so no against_baseline acceptance criterion can be evaluated", r.Baseline)})
	}
	return v
}

func metricSteps(spec domain.PlanSpec) []string {
	if step := spec.Research.PrimaryStep; step != "" {
		return []string{step}
	}
	upstream := map[string]bool{}
	var steps []string
	for _, s := range spec.Steps {
		if s.EffectiveScope() != domain.PlanSlotScopeMatrix {
			continue
		}
		steps = append(steps, s.Name)
		for _, dep := range s.After {
			name, _, _ := domain.ParseAfterDep(dep)
			upstream[name] = true
		}
		for _, ref := range s.Uses {
			if use, ok := domain.ParseUseRef(ref); ok && use.Kind == domain.UseRefStep {
				upstream[use.Step] = true
			}
		}
	}
	return slices.DeleteFunc(steps, func(name string) bool { return upstream[name] })
}

func flatFields(raw json.RawMessage, includeObjects bool) map[string]any {
	var obj map[string]any
	if domain.UnmarshalJSONNumbers(raw, &obj) != nil || obj == nil {
		return nil
	}
	flat := map[string]any{}
	var visit func(map[string]any, string)
	visit = func(m map[string]any, prefix string) {
		for _, k := range slices.Sorted(maps.Keys(m)) {
			if nested, ok := m[k].(map[string]any); ok {
				visit(nested, prefix+k+".")
				if !includeObjects {
					continue
				}
			}
			flat[prefix+k] = m[k]
		}
	}
	visit(obj, "")
	return flat
}

// flatCache memoizes flatFields by run for one verification or interpretation
// pass. Its maps are shared, and ObservedConfig keeps them: never write to one.
type flatCache struct {
	metrics, configs map[string]json.RawMessage
	fields           map[flatKey]map[string]any
}

type flatKey struct {
	runID                  string
	config, includeObjects bool
}

func newFlatCache(runs []domain.Run, configs map[string]json.RawMessage) *flatCache {
	return &flatCache{metrics: metricsByRun(runs), configs: configs, fields: map[flatKey]map[string]any{}}
}

func (c *flatCache) get(runID string, config, includeObjects bool) map[string]any {
	key := flatKey{runID, config, includeObjects}
	flat, ok := c.fields[key]
	if !ok {
		source := c.metrics
		if config {
			source = c.configs
		}
		flat = flatFields(source[runID], includeObjects)
		c.fields[key] = flat
	}
	return flat
}

// VerifyPlanObserved compares successful matrix runs with the declared design.
func VerifyPlanObserved(spec domain.PlanSpec, variants []domain.Variant, runs []domain.Run, configs map[string]json.RawMessage, baselineDrifts []domain.BriefCodeDrift) *domain.PlanDesignVerification {
	v := VerifyPlanPreSubmit(spec, baselineDrifts)
	if v == nil {
		return nil
	}
	byID := map[string]domain.Variant{}
	names := map[string]bool{}
	for _, variant := range variants {
		byID[variant.ID] = variant
		names[variant.Name] = true
	}
	observations := make([]Observation, 0, len(runs))
	var acceptance []Observation
	for _, run := range runs {
		variant, found := byID[run.VariantID]
		o := Observation{StepName: run.StepName, MatrixVars: run.MatrixVars, VariantID: run.VariantID, VariantName: variant.Name, Run: run}
		if run.VariantRevision != nil {
			o.Revision = *run.VariantRevision
		}
		observations = append(observations, o)
		if found && run.VariantRevision != nil {
			acceptance = append(acceptance, o)
		}
	}
	candidates := slices.Clone(spec.Variants)
	if len(candidates) == 0 {
		for _, variant := range variants {
			candidates = append(candidates, variant.Name)
		}
	}
	var acceptErr error
	if r := spec.Research.Baseline; r != "" && !names[r] {
		acceptErr = fmt.Errorf("%w: baseline variant %q not found", domain.ErrNotFound, r)
	}
	return verifyObserved(v, spec, observed{
		observations: observations, acceptance: acceptance, configs: configs, candidates: candidates, acceptErr: acceptErr,
	})
}

// VerifyPlanObservedObservations compares successful matrix observations of one plan with its
// declared design. The report gives the group axes and baseline value of a grouped comparison.
// An exploratory grouped sweep evaluates no against_baseline acceptance criterion.
func VerifyPlanObservedObservations(spec domain.PlanSpec, obs []Observation, report *domain.CompareReport, baselineDriftFindings []domain.DesignFinding, isExploratoryGroupBy bool) *domain.PlanDesignVerification {
	if spec.Research == nil {
		return nil
	}
	v := preSubmit(spec, baselineDriftFindings)
	in := observed{observations: obs, acceptance: obs, configs: observationConfigs(obs), candidates: planCandidates(spec), exploratory: isExploratoryGroupBy}
	if report != nil {
		in.groupBy = report.GroupBy
		if len(report.BaselineValue) > 0 {
			in.baselineValue = normalizedVars(report.BaselineValue)
		}
	}
	if len(in.candidates) == 0 {
		names := map[string]bool{}
		for _, o := range obs {
			if o.VariantName != "" {
				names[o.VariantName] = true
			}
		}
		in.candidates = slices.Collect(maps.Keys(names))
	}
	return verifyObserved(v, spec, in)
}

type observed struct {
	observations []Observation
	// acceptance holds the observations whose variant and revision acceptance can name.
	acceptance    []Observation
	configs       map[string]json.RawMessage
	candidates    []string
	groupBy       []string
	baselineValue map[string]any
	exploratory   bool
	acceptErr     error
}

// verifyCell is one matrix cell of a candidate: an arm's pure coordinates, or a variant's
// group and residual coordinates. Sibling steps share its config.
type verifyCell struct{ planID, candidate, groupKey, residualKey string }

func verifyObserved(v *domain.PlanDesignVerification, spec domain.PlanSpec, in observed) *domain.PlanDesignVerification {
	r := spec.Research
	arms := spec.HasArms()
	cells := map[int]verifyCell{}
	groupKeys := map[int]map[string]any{}
	reports := map[int]map[string]any{}
	// A sibling step can supply a missing key, but cannot override a reported value.
	coverage := map[verifyCell]map[string]any{}
	var eligible []Observation
	var terminalFailure, active bool
	type obsKey struct{ plan, slot, run string }
	seen := map[obsKey]bool{}
	var runs []domain.Run
	for _, o := range in.observations {
		run := o.Run
		if run.Scope != domain.RunScopeMatrix || run.SupersededBy != "" || seen[obsKey{o.PlanID, o.SlotID, run.ID}] {
			continue
		}
		if run.Status != domain.RunStatusSucceeded {
			if run.Status.IsTerminal() {
				terminalFailure = true
			} else {
				active = true
			}
			continue
		}
		seen[obsKey{o.PlanID, o.SlotID, run.ID}] = true
		eligible = append(eligible, o)
		runs = append(runs, run)
	}
	flat := newFlatCache(runs, in.configs)
	sortKey := func(o Observation) string { return cellKey(o.MatrixVars) }
	slices.SortFunc(eligible, func(a, b Observation) int {
		return cmp.Or(cmp.Compare(a.VariantName, b.VariantName), cmp.Compare(a.ArmName, b.ArmName), cmp.Compare(a.StepName, b.StepName),
			cmp.Compare(sortKey(a), sortKey(b)), cmp.Compare(a.Run.ID, b.Run.ID), cmp.Compare(a.PlanID, b.PlanID), cmp.Compare(a.SlotID, b.SlotID))
	})
	for i, o := range eligible {
		c := verifyCell{planID: o.PlanID}
		if arms {
			c.candidate, c.residualKey = "arm:"+o.ArmName, cellKey(o.MatrixVars)
		} else {
			var group map[string]any
			if len(in.groupBy) > 0 {
				group = normalizedVars(pickVars(o.MatrixVars, in.groupBy))
				groupKeys[i] = group
			}
			_, residual := domain.ResidualMatrixVars(o.MatrixVars, in.groupBy)
			c.candidate, c.groupKey, c.residualKey = "variant:"+o.VariantID, domain.CanonicalGroupValuesKey(group), residual
		}
		cells[i] = c
		if _, ok := coverage[c]; !ok {
			coverage[c] = nil
		}
		if config := flat.get(o.Run.ID, true, false); config != nil {
			reports[i] = config
			if coverage[c] == nil {
				coverage[c] = map[string]any{}
			}
			maps.Copy(coverage[c], config)
		}
	}
	if len(eligible) == 0 && (!terminalFailure || active) {
		return v
	}
	v.Phase = "observed"
	if len(eligible) == 0 {
		v.Findings = append(v.Findings, domain.DesignFinding{Kind: domain.DesignFindingNoSucceededRuns, Phase: v.Phase, Message: "No current matrix run succeeded."})
	} else if !active || terminalFailure {
		// Count distinct candidate/coordinate/step combinations. Expected counts
		// come from the immutable spec even when a blocked slot has no run.
		expected := big.NewInt(int64(len(planCandidates(spec))))
		for _, axis := range spec.Matrix {
			expected.Mul(expected, big.NewInt(int64(len(axis))))
		}
		observedSteps := make(map[string]map[verifyCell]bool)
		for i, o := range eligible {
			if observedSteps[o.StepName] == nil {
				observedSteps[o.StepName] = map[verifyCell]bool{}
			}
			observedSteps[o.StepName][cells[i]] = true
		}
		for _, step := range spec.Steps {
			got := len(observedSteps[step.Name])
			if step.EffectiveScope() == domain.PlanSlotScopeMatrix && expected.Cmp(big.NewInt(int64(got))) > 0 {
				v.Findings = append(v.Findings, domain.DesignFinding{Kind: domain.DesignFindingIncompleteCells, Phase: v.Phase, StepName: step.Name, Expected: expected.String(), Observed: fmt.Sprint(got), Message: fmt.Sprintf("step %q has succeeded runs in %d of %s expected cells", step.Name, got, expected)})
			}
		}
	}
	v.CheckedRuns = len(eligible)
	v.CellsTotal = len(coverage)
	for _, keys := range coverage {
		if keys != nil {
			v.CellsConfigReported++
		}
	}
	v.CellsConfigUnverified = v.CellsTotal - v.CellsConfigReported
	targets := metricSteps(spec)
	controlled := slices.Sorted(maps.Keys(r.ControlledVars))
	values := map[string]map[string]map[string]bool{}
	for i, o := range eligible {
		run := o.Run
		name := o.VariantName
		candidate := name
		var arm *domain.PlanArmSpec
		if arms {
			candidate, arm = o.ArmName, planArm(spec, o.ArmName)
		}
		obs := domain.RunDesignObservation{RunID: run.ID, VariantName: name, ArmName: o.ArmName, GroupValues: groupKeys[i], Revision: o.Revision, StepName: o.StepName, Status: run.Status}
		add := func(kind domain.DesignFindingKind, key, expected, observed, message string) {
			v.Findings = append(v.Findings, domain.DesignFinding{Kind: kind, Phase: v.Phase, RunID: run.ID, VariantName: name, ArmName: o.ArmName, GroupValues: groupKeys[i],
				StepName: o.StepName, Key: key, Expected: expected, Observed: observed, Message: message})
		}
		changed := maps.Clone(r.ChangedVars)
		if changed == nil {
			changed = map[string]any{}
		}
		byArm := r.ChangedVarsByArm[candidate]
		for k := range byArm {
			changed[k] = nil
		}
		if arm != nil {
			for k := range arm.Vars {
				changed[k] = nil
			}
		}
		config, keys := reports[i], coverage[cells[i]]
		if config == nil {
			obs.ConfigReportStatus = "unverified"
			v.ConfigUnverified++
			if len(changed)+len(controlled) > 0 && keys == nil {
				add(domain.DesignFindingConfigUnreported, "", "", "", "no step in this cell reported resolved_config.json")
			}
		} else {
			obs.ConfigReportStatus = "reported"
			obs.ObservedConfig = config
			v.ConfigReported++
			check := func(k string, want any, compareValue bool, kind domain.DesignFindingKind) {
				got, ok := config[k]
				if !ok {
					if _, found := keys[k]; !found {
						add(domain.DesignFindingConfigKeyUnreported, k, "", "", fmt.Sprintf("no step in this cell reported %q", k))
					}
					return
				}
				if compareValue && !canonicalEqual(got, want) {
					add(kind, k, designValue(want), designValue(got), fmt.Sprintf("%q is %s, expected %s", k, designValue(got), designValue(want)))
				}
			}
			isBaseline := r.Baseline != "" && candidate == r.Baseline
			for _, k := range slices.Sorted(maps.Keys(changed)) {
				// Expectations come from the arm, the cell, this candidate's declaration, then the scalar default.
				want, known := any(nil), false
				if arm != nil {
					want, known = arm.Vars[k]
				}
				if !known {
					want, known = o.MatrixVars[k]
				}
				if !known {
					if w, ok := byArm[k]; ok && scalar(w) {
						want, known = w, true
					}
				}
				if !known && scalar(r.ChangedVars[k]) && !isBaseline {
					want = r.ChangedVars[k]
				}
				if !known && want == nil && isBaseline && arm != nil {
					continue // A baseline arm need not report a variable it does not set.
				}
				check(k, want, known || want != nil, domain.DesignFindingIntendedChangeMissing)
			}
			for _, k := range controlled {
				check(k, r.ControlledVars[k], r.ControlledVars[k] != nil, domain.DesignFindingControlledVarChanged)
				if got, ok := config[k]; ok {
					if values[o.StepName] == nil {
						values[o.StepName] = map[string]map[string]bool{}
					}
					if values[o.StepName][k] == nil {
						values[o.StepName][k] = map[string]bool{}
					}
					values[o.StepName][k][designValue(got)] = true
				}
			}
		}
		if slices.Contains(targets, o.StepName) {
			metrics := numericMetrics(run.Metrics)
			obs.MeasuredMetrics = slices.Sorted(maps.Keys(metrics))
			for _, k := range v.RequiredMetrics {
				if _, ok := metrics[k]; !ok {
					obs.MissingRequiredMetrics = append(obs.MissingRequiredMetrics, k)
					add(domain.DesignFindingRequiredMetricMissing, k, "finite number", "", fmt.Sprintf("required metric %q is missing or nonnumeric", k))
				}
			}
		}
		v.Observations = append(v.Observations, obs)
	}
	for _, step := range slices.Sorted(maps.Keys(values)) {
		for _, k := range controlled {
			if distinct := values[step][k]; len(distinct) > 1 {
				observed := strings.Join(slices.Sorted(maps.Keys(distinct)), ", ")
				v.Findings = append(v.Findings, domain.DesignFinding{Kind: domain.DesignFindingControlledVarChanged, Phase: v.Phase, StepName: step, Key: k, Observed: observed, Message: fmt.Sprintf("controlled variable %q varies across %s runs (%s)", k, step, observed)})
			}
		}
	}
	skipped := false
	if len(eligible) > 0 && len(r.AcceptanceCriteria) > 0 {
		skipped = evaluateAcceptance(v, spec, in, targets, flat)
	}
	v.Status = domain.DesignVerificationPass
	if skipped {
		v.Status = domain.DesignVerificationUnverified
	}
	for _, f := range v.Findings {
		switch f.Kind {
		case domain.DesignFindingConfigUnreported, domain.DesignFindingConfigKeyUnreported,
			domain.DesignFindingOperatingPointUnverified, domain.DesignFindingAcceptanceNoCandidates,
			domain.DesignFindingNoSucceededRuns, domain.DesignFindingIncompleteCells:
			v.Status = domain.DesignVerificationUnverified
			continue
		}
		v.Status = domain.DesignVerificationMismatch
		break
	}
	return v
}

// evaluateAcceptance checks each criterion on the newest row of each candidate, step, and group.
// A research baseline names an arm first in a Named Arm plan. The return
// value indicates that a relative criterion could not be verified.
func evaluateAcceptance(v *domain.PlanDesignVerification, spec domain.PlanSpec, in observed, targets []string, flat *flatCache) (skipped bool) {
	r := spec.Research
	arms := spec.HasArms()
	var succeeded []Observation
	for _, o := range in.acceptance {
		if o.Run.Scope == domain.RunScopeMatrix && o.Run.SupersededBy == "" && o.Run.Status == domain.RunStatusSucceeded {
			succeeded = append(succeeded, o)
		}
	}
	for i := range succeeded {
		succeeded[i].CohortID = ""
	}
	rows := buildRows(succeeded, map[string]cohortRows{"": {groupBy: in.groupBy}}).rows
	selector := baselineSelector{grouped: len(in.groupBy) > 0, value: in.baselineValue}
	if r.Baseline != "" {
		if arms && planArm(spec, r.Baseline) != nil {
			selector.arm = r.Baseline
		} else {
			selector.variant = r.Baseline
		}
	}
	base, isBase := selector.resolve(rows)

	err := in.acceptErr
	if err == nil && !finiteStats(rows) {
		err = errNotCanonical
	}
	candidateOf := func(row domain.CompareRow) string {
		if arms {
			return row.ArmName
		}
		return row.VariantName
	}
	candidates := slices.Clone(in.candidates)
	slices.Sort(candidates)
	for _, c := range r.AcceptanceCriteria {
		step := c.StepName
		if step == "" && len(targets) == 1 {
			step = targets[0]
		}
		for _, name := range candidates {
			var picked []int
			groups := map[string]bool{}
			for i, row := range rows {
				group := domain.CanonicalGroupValuesKey(row.GroupValues)
				if candidateOf(row) != name || row.StepName != step || groups[group] {
					continue
				}
				groups[group] = true
				// A query-selected reference group still has an absolute verdict.
				if !isBase[i] || (len(candidates) == 1 && !c.AgainstBaseline && (r.Baseline == "" || name == r.Baseline)) {
					picked = append(picked, i)
				}
			}
			if len(picked) == 0 {
				switch {
				case name == r.Baseline && (!selector.grouped || len(groups) > 0):
					continue
				default:
					picked = []int{-1}
				}
			}
			for _, i := range picked {
				result := domain.AcceptanceResult{Criterion: c, VariantName: name, Status: "unverified", Message: fmt.Sprintf("no usable result for %q on step %q", c.Metric, step)}
				var stat, baseStat domain.CompareMetricStat
				ok := false
				if i >= 0 {
					row := rows[i]
					result.GroupValues = row.GroupValues
					if arms {
						result.VariantName, result.ArmName = row.VariantName, row.ArmName
					}
					stat, ok = row.Metrics[c.Metric]
					if base[i] >= 0 {
						baseStat = rows[base[i]].Metrics[c.Metric]
					}
				} else if arms {
					result.VariantName, result.ArmName = "", name
					if arm := planArm(spec, name); arm != nil {
						result.VariantName = arm.Code
					}
				}
				if in.exploratory && c.AgainstBaseline {
					result.Message = fmt.Sprintf("%s: an exploratory group-by sweep has no pre-declared baseline, so against_baseline acceptance stays unverified", c.Metric)
					v.AcceptanceResults = append(v.AcceptanceResults, result)
					skipped = true
					continue
				}
				if len(c.Condition) > 0 {
					contributors := []domain.CompareMetricStat{stat}
					if c.AgainstBaseline {
						contributors = append(contributors, baseStat)
					}
					result.ConditionStatus, result.ObservedConditions = checkConditions(c, contributors, flat)
				}
				switch {
				case result.ConditionStatus == "mismatch" || result.ConditionStatus == "unverified":
					kind := domain.DesignFindingOperatingPointUnverified
					if result.ConditionStatus == "mismatch" {
						kind, result.Status = domain.DesignFindingOperatingPointMismatch, "condition_mismatch"
					}
					result.Message = conditionMessage(c, result.ConditionStatus, result.ObservedConditions)
					v.Findings = append(v.Findings, domain.DesignFinding{
						Kind: kind, Phase: v.Phase, VariantName: result.VariantName, ArmName: result.ArmName, GroupValues: result.GroupValues, StepName: step, Key: c.Metric,
						Expected: designValue(c.Condition), Observed: strings.Join(result.ObservedConditions, ", "), Message: result.Message,
					})
				case err != nil:
					result.Message = err.Error()
				case step != "" && ok:
					value := stat.Mean
					prefix := ""
					if c.AgainstBaseline {
						candidate := collapseCells(rows[i], stat, nil)
						var baseline domain.CompareMetricCellBreakdown
						if base[i] >= 0 {
							baseline = collapseCells(rows[base[i]], baseStat, nil)
						}
						pair, _, valid := pairedMeanDelta(candidate, baseline)
						if !valid || pair.PairedCellCount == 0 {
							result.Message = fmt.Sprintf("%s has no usable paired baseline observations", c.Metric)
							v.AcceptanceResults = append(v.AcceptanceResults, result)
							skipped = true
							continue
						}
						value = pair.PairedMeanDelta
						means := make([]float64, len(pair.Cells))
						for j, cell := range pair.Cells {
							means[j] = cell.BaselineValue
						}
						baselineMean, _, _, _ := summarizeNumbers(means)
						result.BaselineValue = &baselineMean
						if len(pair.UnpairedBaselineCells)+len(pair.UnpairedCandidateCells) > 0 {
							prefix = fmt.Sprintf("partial overlap (%d matched cells) ", pair.PairedCellCount)
						}
					}
					result.ObservedValue = &value
					result.Message = prefix + fmt.Sprintf("%s %g %s %g", c.Metric, value, c.Comparator, c.Threshold)
					result.Status = "failed"
					if meetsThreshold(c, value) {
						result.Status = "passed"
					}
				}
				if c.AgainstBaseline && result.Status == "unverified" {
					skipped = true
				}
				v.AcceptanceResults = append(v.AcceptanceResults, result)
			}
		}
	}
	return skipped
}

func meetsThreshold(c domain.PlanAcceptanceCriterion, value float64) bool {
	switch c.Comparator {
	case domain.MetricComparatorGT:
		return value > c.Threshold
	case domain.MetricComparatorGTE:
		return value >= c.Threshold
	case domain.MetricComparatorLT:
		return value < c.Threshold
	case domain.MetricComparatorLTE:
		return value <= c.Threshold
	case domain.MetricComparatorEQ:
		return value == c.Threshold
	}
	return false
}

func metricsByRun(runs []domain.Run) map[string]json.RawMessage {
	raw := make(map[string]json.RawMessage, len(runs))
	for _, run := range runs {
		raw[run.ID] = run.Metrics
	}
	return raw
}

// Verify only the observations that contributed to the numeric result. At the
// same specificity a conflict in either source takes precedence over a match.
func checkConditions(c domain.PlanAcceptanceCriterion, contributors []domain.CompareMetricStat, flat *flatCache) (string, []string) {
	expectedCanon := make(map[string]string, len(c.Condition))
	for key, expected := range c.Condition {
		expectedCanon[key] = designValue(expected)
	}
	status := "matched"
	var observed []string
	for _, stat := range contributors {
		if len(stat.Values) == 0 && status != "mismatch" {
			status = "unverified"
		}
		for _, value := range stat.Values {
			sources := []map[string]any{flat.get(value.RunID, false, true), flat.get(value.RunID, true, true)}
			for key, expected := range expectedCanon {
				found := false
				for _, paths := range [][]string{
					{"metric_context." + c.Metric + "." + key, c.Metric + "_condition." + key},
					{"eval_protocol." + key, key},
				} {
					for _, src := range sources {
						for _, path := range paths {
							got, ok := src[path]
							if !ok {
								continue
							}
							found = true
							gotCanon := designValue(got)
							observed = append(observed, fmt.Sprintf("%s %s=%s", value.RunID, path, gotCanon))
							if gotCanon != expected {
								status = "mismatch"
							}
						}
					}
					if found {
						break
					}
				}
				if !found && status != "mismatch" {
					status = "unverified"
				}
			}
		}
	}
	slices.Sort(observed)
	return status, slices.Compact(observed)
}

func conditionMessage(c domain.PlanAcceptanceCriterion, status string, observed []string) string {
	if status == "mismatch" {
		return fmt.Sprintf("%s measured under %s cannot satisfy required condition %s", c.Metric, strings.Join(observed, ", "), designValue(c.Condition))
	}
	return fmt.Sprintf("%s condition %s is unverified because required measurement condition was not reported", c.Metric, designValue(c.Condition))
}

// FormatDesignWarnings renders one warning per finding in verification order.
func FormatDesignWarnings(v *domain.PlanDesignVerification) []string {
	if v == nil {
		return nil
	}
	var warnings []string
	for _, f := range v.Findings {
		prefix := string(f.Kind)
		if f.RunID != "" {
			prefix += fmt.Sprintf(" [%s/%s %s]", f.VariantName, f.StepName, f.RunID)
		}
		warnings = append(warnings, prefix+": "+f.Message)
	}
	return warnings
}
