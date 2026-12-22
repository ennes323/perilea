package domain

import (
	"encoding/json"
	"fmt"
	"io/fs"
	"maps"
	"slices"
	"strings"
)

type OnUpstreamFailure string

const (
	OnUpstreamFailureSkip       OnUpstreamFailure = "skip"
	OnUpstreamFailureRunPartial OnUpstreamFailure = "run_partial"
)

func (m OnUpstreamFailure) Valid() bool {
	return m == OnUpstreamFailureSkip || m == OnUpstreamFailureRunPartial
}

type PlanArtifactSpec struct {
	Name string `json:"name"`
	Path string `json:"path"`
}

type PlanStepSpec struct {
	Name                string             `json:"name"`
	Kind                string             `json:"kind,omitempty"`
	Scope               PlanSlotScope      `json:"scope,omitempty"`
	Code                string             `json:"code,omitempty"`
	After               []string           `json:"after,omitempty"`
	Uses                map[string]string  `json:"uses,omitempty"`
	OnUpstreamFailure   OnUpstreamFailure  `json:"on_upstream_failure,omitempty"`
	GPUs                int                `json:"gpus,omitempty"`
	GPUMemoryMiB        int64              `json:"gpu_memory_mib,omitempty"`
	Nodes               []string           `json:"nodes,omitempty"`
	Command             []string           `json:"command"`
	Env                 map[string]string  `json:"env,omitempty"`
	VenvPath            string             `json:"venv_path,omitempty"`
	StallTimeoutSeconds int64              `json:"stall_timeout_seconds,omitempty"`
	ResultFiles         []string           `json:"result_files,omitempty"`
	Artifacts           []PlanArtifactSpec `json:"artifacts,omitempty"`
}

func (s PlanStepSpec) EffectiveScope() PlanSlotScope {
	if s.Scope == "" {
		return PlanSlotScopeMatrix
	}
	return s.Scope
}

func (s PlanStepSpec) EffectiveKind() string {
	if s.Kind == "" {
		return s.Name
	}
	return s.Kind
}

func (s PlanStepSpec) EffectiveOnUpstreamFailure() OnUpstreamFailure {
	if s.OnUpstreamFailure == "" {
		return OnUpstreamFailureSkip
	}
	return s.OnUpstreamFailure
}

type PlanSchedulingSpec struct {
	Nodes                 []string         `json:"nodes,omitempty"`
	PreferSameNodeForDeps bool             `json:"prefer_same_node_for_deps,omitempty"`
	ReuseCompleted        *bool            `json:"reuse_completed,omitempty"`
	MaxRetries            int              `json:"max_retries,omitempty"`
	GPUPacking            GPUPackingPolicy `json:"gpu_packing,omitempty"`
}

func (s PlanSchedulingSpec) EffectiveGPUPacking() GPUPackingPolicy {
	return s.GPUPacking.Effective()
}

func (s PlanSchedulingSpec) ShouldReuseCompleted() bool {
	if s.ReuseCompleted == nil {
		return true
	}
	return *s.ReuseCompleted
}

// PlanArmSpec labels an existing Variant's code with plan-only scalar vars and per-step extra argv.
type PlanArmSpec struct {
	Name      string              `json:"name"`
	Code      string              `json:"code"`
	Vars      map[string]any      `json:"vars,omitempty"`
	ExtraArgs map[string][]string `json:"extra_args,omitempty"`
}

type PlanSpec struct {
	Experiment string             `json:"experiment"`
	Name       string             `json:"name,omitempty"`
	Variants   []string           `json:"variants,omitempty"`
	Arms       []PlanArmSpec      `json:"arms,omitempty"`
	Matrix     map[string][]any   `json:"matrix,omitempty"`
	Steps      []PlanStepSpec     `json:"steps"`
	Scheduling PlanSchedulingSpec `json:"scheduling,omitempty"`
	Research   *PlanResearchSpec  `json:"research,omitempty"`
}

// HasArms reports whether the plan declares Named Arms instead of plain variants.
func (p PlanSpec) HasArms() bool {
	return len(p.Arms) > 0
}

// UpstreamManifestEntry describes one Hub-collected upstream run for scope="plan" fan-in steps.
type UpstreamManifestEntry struct {
	SlotID          string            `json:"slot_id"`
	StepName        string            `json:"step_name"`
	VariantName     string            `json:"variant_name,omitempty"`
	VariantID       string            `json:"variant_id,omitempty"`
	VariantRevision *int              `json:"variant_revision,omitempty"`
	MatrixVars      map[string]any    `json:"matrix_vars,omitempty"`
	ArmName         string            `json:"arm_name,omitempty"`
	ArmVars         map[string]any    `json:"arm_vars,omitempty"`
	RunID           string            `json:"run_id"`
	Status          RunStatus         `json:"status"`
	HubRunDir       string            `json:"hub_run_dir"`
	OutputLogPath   string            `json:"output_log_path,omitempty"`
	ResultPaths     map[string]string `json:"result_paths,omitempty"`
}

type UpstreamManifest struct {
	PlanID       string                  `json:"plan_id"`
	ExperimentID string                  `json:"experiment_id"`
	StepName     string                  `json:"step_name"`
	Entries      []UpstreamManifestEntry `json:"entries"`
}

// ParseAfterDep parses a step "after" reference: either "<step>" or "all(<step>)".
func ParseAfterDep(expr string) (stepName string, allCells bool, ok bool) {
	expr = strings.TrimSpace(expr)
	if expr == "" {
		return "", false, false
	}
	if inner, found := strings.CutPrefix(expr, "all("); found {
		if !strings.HasSuffix(inner, ")") {
			return "", false, false
		}
		name := strings.TrimSpace(strings.TrimSuffix(inner, ")"))
		if name == "" || strings.ContainsAny(name, "()") {
			return "", false, false
		}
		return name, true, true
	}
	if strings.ContainsAny(expr, "()") {
		return "", false, false
	}
	return expr, false, true
}

// ParseUseRef parses a "uses" value of the form "@<step>:<artifact_name>".
func ParseUseRef(ref string) (stepName, artifactName string, ok bool) {
	body, found := strings.CutPrefix(strings.TrimSpace(ref), "@")
	if !found {
		return "", "", false
	}
	step, art, sep := strings.Cut(body, ":")
	step, art = strings.TrimSpace(step), strings.TrimSpace(art)
	if !sep || step == "" || art == "" {
		return "", "", false
	}
	return step, art, true
}

func validateSafeRelPath(p string) error {
	if p == "" || p == "." || strings.ContainsAny(p, "\\\x00") || !fs.ValidPath(p) {
		return fmt.Errorf("%w: invalid relative path %q", ErrInvalidArgument, p)
	}
	// The Hub writes the fan-in manifest as a file at the run root.
	if root, _, _ := strings.Cut(p, "/"); root == "upstream_manifest.json" {
		return fmt.Errorf("%w: path %q conflicts with the upstream manifest", ErrInvalidArgument, p)
	}
	return nil
}

func (p PlanSpec) Validate() error {
	if strings.TrimSpace(p.Experiment) == "" {
		return fmt.Errorf("%w: plan experiment is required", ErrInvalidArgument)
	}
	if len(p.Steps) == 0 {
		return fmt.Errorf("%w: plan requires at least one step", ErrInvalidArgument)
	}
	if p.Scheduling.MaxRetries < 0 {
		return fmt.Errorf("%w: max_retries must be nonnegative", ErrInvalidArgument)
	}
	if p.Scheduling.GPUPacking != "" && !p.Scheduling.GPUPacking.Valid() {
		return fmt.Errorf("%w: invalid scheduling.gpu_packing %q (expected auto, spread, or pack)", ErrInvalidArgument, p.Scheduling.GPUPacking)
	}
	if len(p.Variants) > 0 && len(p.Arms) > 0 {
		return fmt.Errorf("%w: plan cannot declare both variants and arms", ErrInvalidArgument)
	}
	seenVariants := make(map[string]bool, len(p.Variants))
	for _, v := range p.Variants {
		if strings.TrimSpace(v) == "" {
			return fmt.Errorf("%w: empty variant name in plan", ErrInvalidArgument)
		}
		if seenVariants[v] {
			return fmt.Errorf("%w: duplicate variant %q in plan", ErrInvalidArgument, v)
		}
		seenVariants[v] = true
	}
	for axis, vals := range p.Matrix {
		if strings.TrimSpace(axis) == "" {
			return fmt.Errorf("%w: empty matrix axis name", ErrInvalidArgument)
		}
		if len(vals) == 0 {
			return fmt.Errorf("%w: matrix axis %q must have at least one value", ErrInvalidArgument, axis)
		}
		seen := make(map[string]bool, len(vals))
		for _, value := range vals {
			key, err := CanonicalJSON(value)
			if err != nil {
				return fmt.Errorf("%w: matrix axis %q: %v", ErrInvalidArgument, axis, err)
			}
			if seen[string(key)] {
				return fmt.Errorf("%w: duplicate value in matrix axis %q", ErrInvalidArgument, axis)
			}
			seen[string(key)] = true
		}
	}

	stepMap := make(map[string]PlanStepSpec, len(p.Steps))
	hasMatrixStep := false
	for _, step := range p.Steps {
		if strings.TrimSpace(step.Name) == "" {
			return fmt.Errorf("%w: step name is required", ErrInvalidArgument)
		}
		if _, dup := stepMap[step.Name]; dup {
			return fmt.Errorf("%w: duplicate step name %q", ErrInvalidArgument, step.Name)
		}
		scope := step.EffectiveScope()
		if !scope.Valid() {
			return fmt.Errorf("%w: step %q has invalid scope %q", ErrInvalidArgument, step.Name, step.Scope)
		}
		if scope == PlanSlotScopePlan && len(step.Nodes) > 0 {
			return fmt.Errorf("%w: step %q cannot specify nodes: plan-scoped steps always run on a Hub local node", ErrInvalidArgument, step.Name)
		}
		for _, node := range step.Nodes {
			if strings.TrimSpace(node) == "" {
				return fmt.Errorf("%w: step %q has an empty node name", ErrInvalidArgument, step.Name)
			}
		}
		if scope == PlanSlotScopeMatrix {
			hasMatrixStep = true
		} else if strings.TrimSpace(step.Code) == "" {
			return fmt.Errorf("%w: plan-scoped step %q requires code variant or git ref", ErrInvalidArgument, step.Name)
		}
		if !step.EffectiveOnUpstreamFailure().Valid() {
			return fmt.Errorf("%w: step %q has invalid on_upstream_failure %q", ErrInvalidArgument, step.Name, step.OnUpstreamFailure)
		}
		if step.GPUs < 0 {
			return fmt.Errorf("%w: step %q gpus must be nonnegative", ErrInvalidArgument, step.Name)
		}
		if step.GPUMemoryMiB < 0 {
			return fmt.Errorf("%w: step %q gpu_memory_mib must be nonnegative", ErrInvalidArgument, step.Name)
		}
		if step.GPUMemoryMiB > 0 && step.GPUs == 0 {
			return fmt.Errorf("%w: step %q gpu_memory_mib requires gpus >= 1", ErrInvalidArgument, step.Name)
		}
		if step.StallTimeoutSeconds < 0 {
			return fmt.Errorf("%w: step %q stall_timeout_seconds must be nonnegative", ErrInvalidArgument, step.Name)
		}
		if len(step.Command) == 0 || step.Command[0] == "" {
			return fmt.Errorf("%w: step %q command is required", ErrInvalidArgument, step.Name)
		}
		for k, v := range step.Env {
			if k == "" || strings.ContainsAny(k, "=\x00") || strings.ContainsRune(v, 0) {
				return fmt.Errorf("%w: step %q has invalid env variable %q", ErrInvalidArgument, step.Name, k)
			}
		}
		for _, rel := range step.ResultFiles {
			if err := validateSafeRelPath(rel); err != nil {
				return fmt.Errorf("step %q result_files: %w", step.Name, err)
			}
		}
		artifactNames := make(map[string]bool, len(step.Artifacts))
		for _, art := range step.Artifacts {
			if strings.TrimSpace(art.Name) == "" {
				return fmt.Errorf("%w: step %q artifact name is required", ErrInvalidArgument, step.Name)
			}
			if artifactNames[art.Name] {
				return fmt.Errorf("%w: step %q has duplicate artifact name %q", ErrInvalidArgument, step.Name, art.Name)
			}
			artifactNames[art.Name] = true
			if err := validateSafeRelPath(art.Path); err != nil {
				return fmt.Errorf("step %q artifact %q: %w", step.Name, art.Name, err)
			}
		}
		stepMap[step.Name] = step
	}
	if hasMatrixStep && len(p.Variants) == 0 && len(p.Arms) == 0 {
		return fmt.Errorf("%w: matrix-scoped steps require at least one variant or arm", ErrInvalidArgument)
	}
	if err := p.validateArms(stepMap); err != nil {
		return err
	}

	// Validate step references and check DAG acyclicity.
	deps := make(map[string][]string, len(p.Steps))
	for _, step := range p.Steps {
		scope := step.EffectiveScope()
		for _, afterExpr := range step.After {
			depStep, allCells, ok := ParseAfterDep(afterExpr)
			if !ok {
				return fmt.Errorf("%w: step %q has invalid after %q", ErrInvalidArgument, step.Name, afterExpr)
			}
			target, exists := stepMap[depStep]
			if !exists {
				return fmt.Errorf("%w: step %q depends on unknown step %q", ErrInvalidArgument, step.Name, depStep)
			}
			if depStep == step.Name {
				return fmt.Errorf("%w: step %q cannot depend on itself", ErrInvalidArgument, step.Name)
			}
			if scope == PlanSlotScopeMatrix && target.EffectiveScope() == PlanSlotScopePlan && !allCells {
				// Allowed: a matrix step may wait on a plan-scoped step.
			}
			if !slices.Contains(deps[step.Name], depStep) {
				deps[step.Name] = append(deps[step.Name], depStep)
			}
		}
		if err := ValidateEnvNames("ref", slices.Collect(maps.Keys(step.Uses))); err != nil {
			return fmt.Errorf("step %q: %w", step.Name, err)
		}
		for alias, ref := range step.Uses {
			if strings.TrimSpace(alias) == "" || strings.ContainsAny(alias, "=\x00") {
				return fmt.Errorf("%w: step %q has invalid uses alias %q", ErrInvalidArgument, step.Name, alias)
			}
			depStep, _, ok := ParseUseRef(ref)
			if !ok {
				return fmt.Errorf("%w: step %q has invalid uses ref %q", ErrInvalidArgument, step.Name, ref)
			}
			if _, exists := stepMap[depStep]; !exists {
				return fmt.Errorf("%w: step %q uses unknown step %q", ErrInvalidArgument, step.Name, depStep)
			}
			if depStep == step.Name {
				return fmt.Errorf("%w: step %q cannot use artifact from itself", ErrInvalidArgument, step.Name)
			}
			if !slices.Contains(deps[step.Name], depStep) {
				deps[step.Name] = append(deps[step.Name], depStep)
			}
		}
	}

	// 3-color DFS cycle detection.
	color := make(map[string]int, len(p.Steps)) // 0=unvisited, 1=visiting, 2=done
	var visit func(string) error
	visit = func(name string) error {
		color[name] = 1
		for _, dep := range deps[name] {
			if color[dep] == 1 {
				return fmt.Errorf("%w: step dependency cycle involving %q and %q", ErrInvalidArgument, name, dep)
			}
			if color[dep] == 0 {
				if err := visit(dep); err != nil {
					return err
				}
			}
		}
		color[name] = 2
		return nil
	}
	for _, step := range p.Steps {
		if color[step.Name] == 0 {
			if err := visit(step.Name); err != nil {
				return err
			}
		}
	}
	if p.Research != nil {
		if err := p.Research.Validate(); err != nil {
			return err
		}
	}
	return nil
}

func (p PlanSpec) validateArms(steps map[string]PlanStepSpec) error {
	seen := make(map[string]bool, len(p.Arms))
	for _, arm := range p.Arms {
		if strings.TrimSpace(arm.Name) == "" {
			return fmt.Errorf("%w: arm name is required", ErrInvalidArgument)
		}
		if seen[arm.Name] {
			return fmt.Errorf("%w: duplicate arm %q in plan", ErrInvalidArgument, arm.Name)
		}
		seen[arm.Name] = true
		if strings.TrimSpace(arm.Code) == "" {
			return fmt.Errorf("%w: arm %q requires code variant", ErrInvalidArgument, arm.Name)
		}
		for key, value := range arm.Vars {
			if strings.TrimSpace(key) == "" {
				return fmt.Errorf("%w: arm %q has an empty vars key", ErrInvalidArgument, arm.Name)
			}
			if _, collides := p.Matrix[key]; collides {
				return fmt.Errorf("%w: arm %q vars key %q collides with matrix axis", ErrInvalidArgument, arm.Name, key)
			}
			switch value.(type) {
			case string, bool, json.Number, float32, float64, int, int8, int16, int32, int64, uint, uint8, uint16, uint32, uint64:
			default:
				return fmt.Errorf("%w: arm %q vars[%q] must be a string, number, or boolean", ErrInvalidArgument, arm.Name, key)
			}
		}
		for stepName := range arm.ExtraArgs {
			step, exists := steps[stepName]
			if !exists {
				return fmt.Errorf("%w: arm %q extra_args names unknown step %q", ErrInvalidArgument, arm.Name, stepName)
			}
			if step.EffectiveScope() != PlanSlotScopeMatrix {
				return fmt.Errorf("%w: arm %q extra_args names plan-scoped step %q", ErrInvalidArgument, arm.Name, stepName)
			}
		}
		for _, step := range p.Steps {
			if step.EffectiveScope() != PlanSlotScopeMatrix {
				continue
			}
			for _, key := range ExtractCommandPlaceholders(AssembleArmCommand(step.Command, arm.ExtraArgs[step.Name])) {
				_, inVars := arm.Vars[key]
				_, inMatrix := p.Matrix[key]
				if !inVars && !inMatrix {
					return fmt.Errorf("%w: arm %q step %q command has unresolved placeholder {%s}", ErrInvalidArgument, arm.Name, step.Name, key)
				}
			}
		}
	}
	return nil
}

func (r PlanResearchSpec) Validate() error {
	for k, v := range r.ChangedVars {
		if strings.TrimSpace(k) == "" {
			return fmt.Errorf("%w: research changed_vars key cannot be empty", ErrInvalidArgument)
		}
		if _, err := CanonicalJSON(v); err != nil {
			return fmt.Errorf("%w: research changed_vars[%q]: %v", ErrInvalidArgument, k, err)
		}
	}
	for arm, vars := range r.ChangedVarsByArm {
		if strings.TrimSpace(arm) == "" {
			return fmt.Errorf("%w: research changed_vars_by_arm arm name cannot be empty", ErrInvalidArgument)
		}
		for k, v := range vars {
			if strings.TrimSpace(k) == "" {
				return fmt.Errorf("%w: research changed_vars_by_arm[%q] key cannot be empty", ErrInvalidArgument, arm)
			}
			if _, err := CanonicalJSON(v); err != nil {
				return fmt.Errorf("%w: research changed_vars_by_arm[%q][%q]: %v", ErrInvalidArgument, arm, k, err)
			}
		}
	}
	for k, v := range r.ControlledVars {
		if strings.TrimSpace(k) == "" {
			return fmt.Errorf("%w: research controlled_vars key cannot be empty", ErrInvalidArgument)
		}
		if _, err := CanonicalJSON(v); err != nil {
			return fmt.Errorf("%w: research controlled_vars[%q]: %v", ErrInvalidArgument, k, err)
		}
	}
	for _, metric := range r.RequiredMetrics {
		if strings.TrimSpace(metric) == "" {
			return fmt.Errorf("%w: research required_metrics entry cannot be empty", ErrInvalidArgument)
		}
	}
	for _, metric := range r.SideEffectMetrics {
		if strings.TrimSpace(metric) == "" {
			return fmt.Errorf("%w: research side_effect_metrics entry cannot be empty", ErrInvalidArgument)
		}
	}
	for i, c := range r.AcceptanceCriteria {
		if strings.TrimSpace(c.Metric) == "" {
			return fmt.Errorf("%w: research acceptance_criteria[%d] metric is required", ErrInvalidArgument, i)
		}
		if !c.Comparator.Valid() {
			return fmt.Errorf("%w: research acceptance_criteria[%d] has invalid comparator %q", ErrInvalidArgument, i, c.Comparator)
		}
		for ck, cv := range c.Condition {
			if strings.TrimSpace(ck) == "" {
				return fmt.Errorf("%w: research acceptance_criteria[%d] condition key cannot be empty", ErrInvalidArgument, i)
			}
			if _, err := CanonicalJSON(cv); err != nil {
				return fmt.Errorf("%w: research acceptance_criteria[%d] condition[%q]: %v", ErrInvalidArgument, i, ck, err)
			}
		}
	}
	for _, q := range r.AddressesQuestions {
		if strings.TrimSpace(q) == "" {
			return fmt.Errorf("%w: research addresses_questions entry cannot be empty", ErrInvalidArgument)
		}
	}
	for i, alt := range r.AlternativeHypotheses {
		if strings.TrimSpace(alt.Name) == "" {
			return fmt.Errorf("%w: research alternative_hypotheses[%d] name is required", ErrInvalidArgument, i)
		}
	}
	if r.ResourceBudget != nil {
		if r.ResourceBudget.MaxRuns < 0 {
			return fmt.Errorf("%w: research resource_budget.max_runs must be nonnegative", ErrInvalidArgument)
		}
		if r.ResourceBudget.MaxGPURuns < 0 {
			return fmt.Errorf("%w: research resource_budget.max_gpu_runs must be nonnegative", ErrInvalidArgument)
		}
	}
	return nil
}
