package compare

import (
	"cmp"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"maps"
	"slices"

	"github.com/ennes323/perilea/internal/domain"
)

// Observation is one run as one comparison cohort sees it.
// MatrixVars holds the pure matrix coordinates, without arm vars.
// ObservedConfig is the run's decoded resolved_config.json object, or nil.
type Observation struct {
	PlanID, SlotID, StepName, CohortID, ArmName string
	ArmVars, MatrixVars                         map[string]any
	VariantID, VariantName                      string
	Revision, LatestRevision                    int
	// SnapshotCommit and CodeTreeHash are the variant's, used for a latest-revision row
	// whose runs record none.
	SnapshotCommit, CodeTreeHash string
	Run                          domain.Run
	// Build fills an empty MetricsDigest from Run.Metrics for v2, an empty ConfigState from
	// ObservedConfig ("reported" or "not_requested"), and an empty ConfigDigest of a reported config.
	MetricsDigest, ConfigState, ConfigDigest string
	ObservedConfig                           map[string]any
}

// CohortInput selects the rows, residual cells, and baseline of one cohort.
// With Cohort.GroupBy and no BaselineValue the cohort is an exploratory sweep without a baseline.
type CohortInput struct {
	Cohort          domain.CompareCohort
	BaselineVariant string
	BaselineArm     string
	BaselineValue   map[string]any
	// BaselineSource is "query" or "plan_research". Only a query baseline sets row deltas.
	BaselineSource string
	Research       *domain.PlanResearchSpec
	PlanSpec       *domain.PlanSpec
}

// BuildRequest is one comparison. Without Cohorts, Build compares one general cohort
// that takes its group axes and baseline from Query.
type BuildRequest struct {
	Query        domain.CompareQuery
	Cohorts      []CohortInput
	Observations []Observation
	// VerificationObservations feed design verification; without them it uses Observations.
	VerificationObservations []Observation
	Research                 *domain.PlanResearchSpec
	PlanSpec                 *domain.PlanSpec
	// ResearchDigest overrides the digest Build computes from Research.
	ResearchDigest string
	// LatestRevisions maps a variant ID to its latest revision for observations without one.
	LatestRevisions       map[string]int
	EmitV2                bool
	BaselineDriftFindings []domain.DesignFinding
	Limitations           []domain.CompareLimitation
}

// BuildOutput is the report, its frozen evidence, and the plan design verification.
type BuildOutput struct {
	Report             *domain.CompareReport
	Evidence           *domain.CompareEvidence
	DesignVerification *domain.PlanDesignVerification
}

// Build aggregates observations into a cmp:v1 comparison, or with EmitV2 a cmp:v2 one.
func Build(req BuildRequest) (BuildOutput, error) {
	query, err := normalizeQuery(req.Query)
	if err != nil {
		return BuildOutput{}, err
	}
	inputs := req.Cohorts
	if len(inputs) == 0 {
		source := ""
		if query.BaselineVariant != "" || query.BaselineArm != "" || len(query.BaselineValue) > 0 {
			source = "query"
		}
		inputs = []CohortInput{{
			Cohort:          domain.CompareCohort{PlanID: query.PlanID, Kind: domain.CompareCohortGeneral, GroupBy: query.GroupBy},
			BaselineVariant: query.BaselineVariant, BaselineArm: query.BaselineArm, BaselineValue: query.BaselineValue,
			BaselineSource: source, Research: req.Research, PlanSpec: req.PlanSpec,
		}}
	}
	cohorts := make([]resolvedCohort, 0, len(inputs))
	byID := make(map[string]cohortRows, len(inputs))
	for _, in := range inputs {
		c, err := resolveCohort(in, req)
		if err != nil {
			return BuildOutput{}, err
		}
		if _, dup := byID[c.cohort.CohortID]; dup {
			return BuildOutput{}, fmt.Errorf("%w: duplicate cohort %q", domain.ErrInvalidArgument, c.cohort.CohortID)
		}
		cohorts = append(cohorts, c)
		byID[c.cohort.CohortID] = cohortRows{groupBy: c.cohort.GroupBy}
	}
	display, err := prepareObservations(req.Observations, byID, req.LatestRevisions, req.EmitV2)
	if err != nil {
		return BuildOutput{}, err
	}
	verification, err := prepareObservations(req.VerificationObservations, nil, req.LatestRevisions, req.EmitV2)
	if err != nil {
		return BuildOutput{}, err
	}
	display = slices.DeleteFunc(display, func(o Observation) bool { return !eligibleRun(o.Run, query.StepName) })
	for i := range cohorts {
		c := &cohorts[i]
		c.cohort.ResidualAxes = residualAxes(c, display)
		if req.EmitV2 {
			byID[c.cohort.CohortID] = cohortRows{groupBy: c.cohort.GroupBy, residualAxes: c.cohort.ResidualAxes}
		}
	}
	built := buildRows(display, byID)
	report := domain.CompareReport{
		Experiment: query.Experiment, PlanID: query.PlanID, BaselineVariant: query.BaselineVariant,
		StepName: query.StepName, AllRevisions: query.AllRevisions,
		MetricNames: built.metricNames, Rows: built.rows, Warnings: built.warnings,
	}
	if req.EmitV2 && query.Mode == "" {
		query.Mode = "partitioned"
		switch {
		case len(cohorts) == 1 && cohorts[0].cohort.Kind == domain.CompareCohortNamedArm:
			query.Mode = "arms"
		case len(query.GroupBy) > 0:
			query.Mode = "grouped"
		}
	}
	if req.EmitV2 {
		report.Mode, report.GroupBy, report.BaselineArm, report.BaselineValue = query.Mode, query.GroupBy, query.BaselineArm, query.BaselineValue
		for _, c := range cohorts {
			report.Cohorts = append(report.Cohorts, c.cohort)
		}
		slices.SortFunc(report.Cohorts, func(a, b domain.CompareCohort) int { return cmp.Compare(a.CohortID, b.CohortID) })
		if len(cohorts) == 1 {
			report.ResidualAxes = slices.Clone(cohorts[0].cohort.ResidualAxes)
		}
	}

	interp := &domain.CompareInterpretation{Limitations: slices.Clone(req.Limitations)}
	if len(cohorts) == 1 {
		c := cohorts[0]
		if c.selector.active() {
			interp.BaselineVariant, interp.BaselineArm, interp.BaselineSource = c.selector.variant, c.selector.arm, c.source
			interp.BaselineGroupValues = c.selector.value
		}
		if req.EmitV2 {
			interp.ResidualAxes = slices.Clone(c.cohort.ResidualAxes)
		}
	}
	if research := cmp.Or(req.Research, researchOf(req.PlanSpec)); research != nil {
		interp.PrimaryMetric = research.PrimaryMetric
	}
	flat := newFlatCache(built.succeeded, observationConfigs(display))
	start := 0
	for start < len(report.Rows) {
		end := start + 1
		for end < len(report.Rows) && report.Rows[end].CohortID == report.Rows[start].CohortID {
			end++
		}
		rows := report.Rows[start:end]
		c := cohorts[slices.IndexFunc(cohorts, func(c resolvedCohort) bool { return c.cohort.CohortID == rows[0].CohortID })]
		base, isBase := c.selector.resolve(rows)
		if c.source != "plan_research" {
			applyBaseline(rows, base)
		}
		interpretRows(interp, rows, cohortInterpretation{
			base: base, isBase: isBase, spec: c.spec, grouped: c.selector.grouped,
			identity: req.EmitV2 && c.identity(), reportMissingBaseline: req.EmitV2 && c.selector.active(),
		}, flat)
		start = end
	}
	// Finite metric values can still overflow a statistic, which JSON cannot hold.
	if !finiteStats(report.Rows) {
		return BuildOutput{}, errNotCanonical
	}
	report.Interpretation = interp

	var verificationSpec *domain.PlanSpec
	if req.PlanSpec != nil && req.PlanSpec.Research != nil {
		verificationSpec = req.PlanSpec
	}
	var dv *domain.PlanDesignVerification
	if verificationSpec != nil {
		source := verification
		if len(req.VerificationObservations) == 0 {
			source = display
		}
		exploratory := len(query.GroupBy) > 0
		dv = VerifyPlanObservedObservations(*verificationSpec, source, &report, req.BaselineDriftFindings, exploratory)
	}

	if req.EmitV2 {
		report.DesignVerification = dv
	}
	if len(report.Rows) == 0 {
		return BuildOutput{Report: &report, DesignVerification: dv}, nil
	}
	var evidence domain.CompareEvidence
	if req.EmitV2 {
		digest := req.ResearchDigest
		research := req.Research
		if r := researchOf(req.PlanSpec); research == nil && r != nil && len(r.MetricDirections) > 0 {
			research = r
		}
		if digest == "" && research != nil {
			if digest, err = researchDigest(*research); err != nil {
				return BuildOutput{}, errNotCanonical
			}
		}
		evidence, err = buildEvidenceV2(report, query, slices.Concat(display, verification), digest, dv)
		if err != nil {
			return BuildOutput{}, errNotCanonical
		}
	} else {
		evidence = buildEvidenceV1(report, query.IncludeArchived)
		if evidence.EvidenceID == "" {
			return BuildOutput{}, errNotCanonical
		}
	}
	report.EvidenceID = evidence.EvidenceID
	return BuildOutput{Report: &report, Evidence: &evidence, DesignVerification: dv}, nil
}

// computeMetricsDigest returns the hex SHA-256 of the canonical metrics object, including
// measurement conditions and explicit nulls. Undecodable metrics hash as raw bytes.
func computeMetricsDigest(rawJSON string) string {
	if rawJSON == "" {
		return ""
	}
	var decoded any
	if err := domain.UnmarshalJSONNumbers([]byte(rawJSON), &decoded); err == nil {
		decoded = normalizedValue(decoded)
		if digest, err := domain.CanonicalDigest(decoded); err == nil {
			return digest
		}
	}
	sum := sha256.Sum256([]byte(rawJSON))
	return hex.EncodeToString(sum[:])
}

func normalizedValue(v any) any {
	if m, ok := v.(map[string]any); ok {
		domain.NormalizeVars(m)
	}
	return v
}

func normalizeQuery(q domain.CompareQuery) (domain.CompareQuery, error) {
	groupBy, err := domain.NormalizeGroupBy(q.GroupBy)
	if err != nil {
		return domain.CompareQuery{}, err
	}
	q.GroupBy = groupBy
	if q.BaselineValue, err = normalizeVars(q.BaselineValue); err != nil {
		return domain.CompareQuery{}, fmt.Errorf("%w: baseline_value: %v", domain.ErrInvalidArgument, err)
	}
	return q, nil
}

type resolvedCohort struct {
	cohort   domain.CompareCohort
	selector baselineSelector
	source   string
	spec     *domain.PlanSpec
	hasArms  bool
}

func (c resolvedCohort) identity() bool {
	return c.cohort.Kind == domain.CompareCohortNamedArm || len(c.cohort.GroupBy) > 0 || c.hasArms
}

func researchOf(spec *domain.PlanSpec) *domain.PlanResearchSpec {
	if spec == nil {
		return nil
	}
	return spec.Research
}

// resolveCohort normalizes a cohort and picks its baseline. Without a query baseline an
// ungrouped cohort uses its research baseline, as an arm name first.
func resolveCohort(in CohortInput, req BuildRequest) (resolvedCohort, error) {
	c := resolvedCohort{cohort: in.Cohort, source: in.BaselineSource, spec: cmp.Or(in.PlanSpec, req.PlanSpec)}
	if c.cohort.Kind == "" {
		c.cohort.Kind = domain.CompareCohortGeneral
	}
	groupBy, err := domain.NormalizeGroupBy(c.cohort.GroupBy)
	if err != nil {
		return resolvedCohort{}, err
	}
	c.cohort.GroupBy = groupBy
	c.cohort.Arms = slices.Clone(c.cohort.Arms)
	slices.SortFunc(c.cohort.Arms, func(a, b domain.CompareCohortArm) int { return cmp.Compare(a.Name, b.Name) })
	c.hasArms = len(c.cohort.Arms) > 0 || (c.spec != nil && c.spec.HasArms())
	c.selector = baselineSelector{variant: in.BaselineVariant, arm: in.BaselineArm, grouped: len(groupBy) > 0}
	if c.selector.value, err = normalizeVars(in.BaselineValue); err != nil {
		return resolvedCohort{}, fmt.Errorf("%w: cohort %q baseline_value: %v", domain.ErrInvalidArgument, c.cohort.CohortID, err)
	}
	research := cmp.Or(in.Research, researchOf(in.PlanSpec), req.Research, researchOf(req.PlanSpec))
	if !c.selector.grouped && c.selector.variant == "" && c.selector.arm == "" && research != nil && research.Baseline != "" {
		if c.isArm(research.Baseline) {
			c.selector.arm = research.Baseline
		} else {
			c.selector.variant = research.Baseline
		}
		c.source = "plan_research"
	}
	if c.selector.active() && c.source == "" {
		c.source = "query"
	}
	c.cohort.EffectiveBaseline = nil
	if c.selector.active() {
		c.cohort.EffectiveBaseline = &domain.CompareEffectiveBaseline{
			Source: c.source, Candidate: cmp.Or(c.selector.arm, c.selector.variant),
			VariantName: c.selector.variant, ArmName: c.selector.arm, Value: c.selector.value,
		}
	}
	return c, nil
}

func (c resolvedCohort) isArm(name string) bool {
	if slices.ContainsFunc(c.cohort.Arms, func(a domain.CompareCohortArm) bool { return a.Name == name }) {
		return true
	}
	return c.spec != nil && slices.ContainsFunc(c.spec.Arms, func(a domain.PlanArmSpec) bool { return a.Name == name })
}

// residualAxes lists the cohort's matrix axes outside its group axes, from the plan when known.
func residualAxes(c *resolvedCohort, observations []Observation) []string {
	axes := map[string]bool{}
	if c.spec != nil && len(c.spec.Matrix) > 0 {
		for axis := range c.spec.Matrix {
			axes[axis] = true
		}
	} else {
		for _, o := range observations {
			if o.CohortID == c.cohort.CohortID {
				for axis := range o.MatrixVars {
					axes[axis] = true
				}
			}
		}
	}
	for _, axis := range c.cohort.GroupBy {
		delete(axes, axis)
	}
	if len(axes) == 0 {
		return nil
	}
	return slices.Sorted(maps.Keys(axes))
}

// prepareObservations copies observations with their defaults filled in. With cohorts it
// rejects an observation of an unknown cohort.
func prepareObservations(in []Observation, cohorts map[string]cohortRows, latest map[string]int, emitV2 bool) ([]Observation, error) {
	out := make([]Observation, 0, len(in))
	for _, o := range in {
		if cohorts != nil {
			if _, ok := cohorts[o.CohortID]; !ok {
				return nil, fmt.Errorf("%w: observation of run %q names unknown cohort %q", domain.ErrInvalidArgument, o.Run.ID, o.CohortID)
			}
		}
		if o.StepName == "" {
			o.StepName = o.Run.StepName
		}
		if o.LatestRevision == 0 {
			if revision, ok := latest[o.VariantID]; ok {
				o.LatestRevision = revision
			}
		}
		if emitV2 && o.MetricsDigest == "" {
			o.MetricsDigest = computeMetricsDigest(string(o.Run.Metrics))
		}
		if o.ConfigState == "" {
			o.ConfigState = "not_requested"
			if o.ObservedConfig != nil {
				o.ConfigState = "reported"
			}
		}
		if o.ConfigDigest == "" && o.ObservedConfig != nil {
			digest, err := domain.CanonicalDigest(o.ObservedConfig)
			if err != nil {
				return nil, fmt.Errorf("%w: config of run %q: %v", domain.ErrInvalidArgument, o.Run.ID, err)
			}
			o.ConfigDigest = digest
		}
		out = append(out, o)
	}
	return out, nil
}

// observationConfigs encodes each reported config for the flat-field cache.
func observationConfigs(observations []Observation) map[string]json.RawMessage {
	configs := map[string]json.RawMessage{}
	for _, o := range observations {
		if o.ObservedConfig == nil {
			continue
		}
		if _, done := configs[o.Run.ID]; done {
			continue
		}
		// prepareObservations already encoded this config for its digest.
		data, _ := domain.CanonicalJSON(o.ObservedConfig)
		configs[o.Run.ID] = data
	}
	return configs
}

func researchDigest(r domain.PlanResearchSpec) (string, error) {
	data, err := domain.CanonicalJSON(r)
	if err != nil {
		return "", err
	}
	var normalized domain.PlanResearchSpec
	if err := domain.UnmarshalJSONNumbers(data, &normalized); err != nil {
		return "", err
	}
	domain.PlanSpec{Research: &normalized}.NormalizeMatrix()
	return domain.CanonicalDigest(normalized)
}

// baselineSelector names the baseline rows of one cohort: a variant or arm, and in a
// grouped cohort a group value. A grouped cohort without a value has no baseline.
type baselineSelector struct {
	variant, arm string
	grouped      bool
	value        map[string]any
}

func (s baselineSelector) active() bool {
	if s.grouped {
		return len(s.value) > 0
	}
	return s.variant != "" || s.arm != ""
}

func (s baselineSelector) matches(row domain.CompareRow) bool {
	return (s.variant == "" || row.VariantName == s.variant) && (s.arm == "" || row.ArmName == s.arm) &&
		(!s.grouped || domain.CanonicalGroupValuesKey(row.GroupValues) == domain.CanonicalGroupValuesKey(s.value))
}

// resolve returns, for rows of one cohort in report order, the index of each row's baseline
// row or -1, and which rows are baseline rows. A named baseline is the newest matching row of
// the same step. A group value alone pairs each row with the same candidate, revision, and
// step in the baseline group.
func (s baselineSelector) resolve(rows []domain.CompareRow) (base []int, isBase []bool) {
	base, isBase = make([]int, len(rows)), make([]bool, len(rows))
	for i := range base {
		base[i] = -1
	}
	if !s.active() {
		return base, isBase
	}
	for i, row := range rows {
		isBase[i] = s.matches(row)
	}
	if s.variant != "" || s.arm != "" {
		first := map[string]int{}
		for i, row := range rows {
			if _, seen := first[row.StepName]; isBase[i] && !seen {
				first[row.StepName] = i
			}
		}
		for i, row := range rows {
			if b, ok := first[row.StepName]; ok {
				base[i] = b
			}
		}
		return base, isBase
	}
	type candidate struct {
		variantName, armName string
		revision             int
		stepName, variantID  string
	}
	key := func(row domain.CompareRow) candidate {
		return candidate{row.VariantName, row.ArmName, row.Revision, row.StepName, row.VariantID}
	}
	first := map[candidate]int{}
	for i, row := range rows {
		if _, seen := first[key(row)]; isBase[i] && !seen {
			first[key(row)] = i
		}
	}
	for i, row := range rows {
		if b, ok := first[key(row)]; ok {
			base[i] = b
		}
	}
	return base, isBase
}
