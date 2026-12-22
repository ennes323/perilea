package domain

// SavedPlanSpec pins submission inputs for slots bound after their prerequisites finish.
// The declared PlanSpec stays at the root of the persisted plans.Spec JSON.
type SavedPlanSpec struct {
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
