package domain

import (
	"cmp"
	"encoding/json"
	"strconv"
	"time"
)

type EnvSpec struct {
	ProjectPath string `json:"project_path,omitempty"`
	Python      string `json:"python,omitempty"`
}

type DatasetSpec struct {
	Name         string   `json:"name"`
	Path         string   `json:"path"`
	ManifestPath string   `json:"manifest_path,omitempty"`
	ManifestHash string   `json:"manifest_hash,omitempty"`
	Exclude      []string `json:"exclude,omitempty"`
}

type BaseWeightSpec struct {
	Name   string `json:"name"`
	Path   string `json:"path"`
	SHA256 string `json:"sha256,omitempty"`
}

type ExperimentConfig struct {
	EnvSpec               *EnvSpec          `json:"env_spec,omitempty"`
	Env                   map[string]string `json:"env,omitempty"`
	Datasets              []DatasetSpec     `json:"datasets,omitempty"`
	BaseWeights           []BaseWeightSpec  `json:"base_weights,omitempty"`
	ResultFiles           []string          `json:"result_files,omitempty"`
	FingerprintIgnoreArgs []string          `json:"ignore_args,omitempty"`
}

// Experiment.Name is the initial name and never changes. CurrentName is set only after a rename.
type Experiment struct {
	ID          string
	Name        string
	CurrentName string `json:",omitempty"`
	Note        string
	Conclusion  string
	RepoPath    string
	Config      ExperimentConfig
	CreatedAt   time.Time
	ArchivedAt  *time.Time
}

// DisplayName returns the name that people and commands use now.
func (e Experiment) DisplayName() string { return cmp.Or(e.CurrentName, e.Name) }

// Variant.Name is the initial name and never changes. CurrentName is set only after a rename.
type Variant struct {
	ID              string
	ExperimentID    string
	Name            string
	CurrentName     string `json:",omitempty"`
	ParentVariantID string
	Note            string
	Conclusion      string
	SnapshotCommit  string
	CodeTreeHash    string
	Revision        int
	SourceBranch    string
	SourceCommit    string
	CreatedAt       time.Time
	ArchivedAt      *time.Time
}

// DisplayName returns the name that people and commands use now.
func (v Variant) DisplayName() string { return cmp.Or(v.CurrentName, v.Name) }

// CurrentNames maps the initial names in a report to the current names of renamed targets.
// Reports keep initial names in every other field, because evidence hashes use them.
type CurrentNames struct {
	Experiment string            `json:"experiment,omitempty"`
	Variants   map[string]string `json:"variants,omitempty"`
}

// ExperimentName returns the current name of the report's experiment. A nil n has no renames.
func (n *CurrentNames) ExperimentName(initial string) string {
	if n == nil {
		return initial
	}
	return cmp.Or(n.Experiment, initial)
}

// VariantName returns the current name of a variant. A nil n has no renames.
func (n *CurrentNames) VariantName(initial string) string {
	if n == nil {
		return initial
	}
	return cmp.Or(n.Variants[initial], initial)
}

type VariantRevision struct {
	VariantID      string
	Revision       int
	SnapshotCommit string
	CodeTreeHash   string
	GitRef         string
	SourceBranch   string
	SourceCommit   string
	CreatedAt      time.Time
}

type Plan struct {
	ID              string
	ExperimentID    string
	ClientRequestID string
	Name            string
	Spec            json.RawMessage
	Status          PlanStatus
	CreatedAt       time.Time
}

type Node struct {
	Warnings        []string `json:"warnings,omitempty"`
	ID              string
	Name            string
	Mode            NodeMode
	SSHTarget       string
	WorkRoot        string
	InstanceID      string
	GPUs            json.RawMessage
	Resources       json.RawMessage
	Cache           json.RawMessage
	Status          NodeStatus
	LastHeartbeatAt *time.Time
	RetiredAt       *time.Time
	// Zero means no limit.
	MaxConcurrentGPURuns int `json:"MaxConcurrentGPURuns,omitempty"`
}

type Run struct {
	ID                string
	ExperimentID      string
	VariantID         string
	BaseVariantID     string
	CreatedByPlanID   string
	SeqScopeID        string
	SeqNum            int
	Scope             RunScope
	Priority          int
	StepName          string
	Kind              string
	Attempt           int
	RetryOfRunID      string
	SupersededBy      string
	IdempotencyKey    string
	VariantRevision   *int
	SnapshotCommit    string
	CodeTreeHash      string
	Fingerprint       string
	MatrixVars        map[string]any
	Command           []string
	DeclaredEnvHash   string
	ActualEnv         json.RawMessage
	DatasetManifests  map[string]string
	BaseWeightsSHA256 map[string]string
	NodeID            string
	GPUIDs            []string
	GPUMemoryMiB      int64
	Status            RunStatus
	HealthFlags       []HealthFlag
	LastStateSeq      int64
	ExitCode          *int
	TermSignal        string
	FailureReason     string
	Metrics           json.RawMessage
	Warnings          []string
	SourceWorktree    string `json:"source_worktree,omitempty"`
	SourceCommit      string `json:"source_commit,omitempty"`
	Dirty             *bool  `json:"dirty,omitempty"`
	CreatedAt         time.Time
	StartedAt         *time.Time
	EndedAt           *time.Time
}

type PlanSlot struct {
	ID           string
	PlanID       string
	StepName     string
	Scope        PlanSlotScope
	VariantID    string
	VariantKey   string
	MatrixKey    string
	CurrentRunID string
	Reused       bool
	Status       PlanSlotStatus
}

type PlanSlotDep struct {
	SlotID          string
	DependsOnSlotID string
	Alias           string
	ArtifactName    string
}

type RunDep struct {
	RunID          string
	DependsOnRunID string
	ArtifactName   string
	ArtifactSHA256 string
	Alias          string
}

type Artifact struct {
	ID        string
	RunID     string
	Name      string
	SHA256    string
	SizeBytes int64
	Pinned    bool
	CreatedAt time.Time
	Locations []ArtifactLocation `json:"locations,omitempty"`
}

// ArtifactRef names one artifact of a run.
type ArtifactRef struct {
	RunID string `json:"run_id"`
	Name  string `json:"name"`
}

type ArtifactLocation struct {
	ID           string
	ArtifactID   string
	LocationKind ArtifactLocationKind
	NodeID       string
	AbsPath      string
	State        ArtifactLocationState
	UpdatedAt    time.Time
}

type Event struct {
	Seq          int64
	TS           time.Time
	ExperimentID string
	PlanID       string
	RunID        string
	Type         string
	Payload      json.RawMessage
}

type SnapshotOptions struct {
	RepoPath               string
	ExpectedCommonDir      string
	VariantID              string
	Revision               int
	GitRef                 string
	CommitMessage          string
	CleanOnly              bool
	MaxUntrackedFileBytes  int64
	MaxUntrackedTotalBytes int64
}

type SnapshotResult struct {
	SnapshotCommit string
	CodeTreeHash   string
	GitRef         string
	SourceWorktree string `json:"source_worktree,omitempty"`
	SourceBranch   string
	SourceCommit   string
	Dirty          bool
	DiffStat       string
	Warnings       []string
}

type DiffResult struct {
	FromRef string
	ToRef   string
	Patch   string
	Stat    string
}

func VariantGitRef(variantID string, revision int) string {
	return "refs/perilea/" + variantID + "/r" + strconv.Itoa(revision)
}

func SmokeGitRef(runID string) string {
	return "refs/perilea/smoke/" + runID
}
