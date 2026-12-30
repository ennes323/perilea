package domain

import (
	"fmt"
	"slices"
)

// SavedPlanSpec pins submission inputs for slots bound after their prerequisites finish.
// The declared PlanSpec stays at the root of the persisted plans.Spec JSON.
type SavedPlanSpec struct {
	Scratch           bool                     `json:"hub_scratch,omitempty"`
	HubExternalInputs []SavedPlanExternalInput `json:"hub_external_inputs,omitempty"`
	PlanSpec
	Config   ExperimentConfig    `json:"hub_config"`
	Inputs   RunInputs           `json:"hub_inputs"`
	Variants map[string]Variant  `json:"hub_variants"`
	StepCode map[string]PlanCode `json:"hub_step_code,omitempty"`
}

type RunInputs struct {
	DataDirs          map[string]string `json:"DataDirs"`
	DatasetManifests  map[string]string `json:"DatasetManifests"`
	BaseWeightsSHA256 map[string]string `json:"BaseWeightsSHA256"`
	Warnings          []string          `json:"Warnings"`
}

type PlanCode struct {
	Key    string `json:"Key"`
	Commit string `json:"Commit"`
	Tree   string `json:"Tree"`
}

func DecodeSavedPlanSpec(raw []byte) (SavedPlanSpec, error) {
	var saved SavedPlanSpec
	if err := UnmarshalJSONNumbers(raw, &saved); err != nil {
		return saved, err
	}
	saved.NormalizeMatrix()
	return saved, nil
}

// SavedPlanExternalInput pins a registered producer artifact to one consumer alias.
type SavedPlanExternalInput struct {
	Step         string `json:"step"`
	Alias        string `json:"alias"`
	RunID        string `json:"run_id"`
	ArtifactID   string `json:"artifact_id"`
	ArtifactName string `json:"artifact_name"`
	SHA256       string `json:"sha256"`
	FileName     string `json:"file_name"`
}

func (in SavedPlanExternalInput) RunDep() RunDep {
	return RunDep{DependsOnRunID: in.RunID, Alias: in.Alias, ArtifactName: in.ArtifactName, ArtifactSHA256: in.SHA256}
}

// EffectiveStep uses durable slot identity, including on recovery and retry.
// The returned value can be changed without mutating the shared step.
func EffectiveStep(saved SavedPlanSpec, slot PlanSlot) (PlanStepSpec, error) {
	i := slices.IndexFunc(saved.Steps, func(s PlanStepSpec) bool { return s.Name == slot.StepName })
	if i < 0 {
		return PlanStepSpec{}, fmt.Errorf("%w: step %q in saved plan", ErrNotFound, slot.StepName)
	}
	step := saved.Steps[i]
	if !saved.HasArms() || step.EffectiveScope() == PlanSlotScopePlan {
		return step, nil
	}
	name, ok := ParsePlanArmVariantKey(slot.VariantKey)
	j := slices.IndexFunc(saved.Arms, func(arm PlanArmSpec) bool { return arm.Name == name })
	if !ok || j < 0 {
		return PlanStepSpec{}, fmt.Errorf("%w: arm for slot %s in saved plan", ErrNotFound, slot.ID)
	}
	override := saved.Arms[j].Steps[step.Name]
	if override.GPUs != nil {
		step.GPUs = *override.GPUs
	}
	if override.GPUMemoryMiB != nil {
		step.GPUMemoryMiB = *override.GPUMemoryMiB
	}
	if override.Nodes != nil {
		step.Nodes = slices.Clone(*override.Nodes)
	}
	return step, step.validateResources()
}
