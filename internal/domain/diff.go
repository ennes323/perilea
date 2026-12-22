package domain

// ConfigDiffEntry captures a single config/arg/env/dataset/weight difference between two refs.
type ConfigDiffEntry struct {
	Field string `json:"field"`
	Left  string `json:"left,omitempty"`
	Right string `json:"right,omitempty"`
}

// DiffReport combines Git code diff and structured run/variant metadata differences.
type DiffReport struct {
	FromRef     string            `json:"from_ref"`
	ToRef       string            `json:"to_ref"`
	FromCommit  string            `json:"from_commit,omitempty"`
	ToCommit    string            `json:"to_commit,omitempty"`
	Stat        string            `json:"stat"`
	Patch       string            `json:"patch"`
	ConfigDiffs []ConfigDiffEntry `json:"config_diffs,omitempty"`
}
