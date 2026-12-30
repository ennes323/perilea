package transport

import (
	"context"
	"encoding/json"
	"io"
	"time"

	"github.com/ennes323/perilea/internal/domain"
)

type BlobRef struct {
	Name   string `json:"name"`
	SHA256 string `json:"sha256"`
}

type DatasetRef struct {
	Name         string `json:"name"`
	ManifestHash string `json:"manifest_hash"`
}

type ArtifactSpec struct {
	Name string `json:"name"`
	Path string `json:"path"`
}

type DiscoveredArtifact struct {
	Name      string `json:"name"`
	RelPath   string `json:"rel_path"`
	SHA256    string `json:"sha256"`
	SizeBytes int64  `json:"size_bytes"`
}

type RunSpec struct {
	RunID                string             `json:"run_id"`
	RunName              string             `json:"run_name"`
	ExperimentID         string             `json:"experiment_id"`
	CodeTreeHash         string             `json:"code_tree_hash"`
	Command              []string           `json:"command"`
	MatrixVars           map[string]any     `json:"matrix_vars"`
	Env                  map[string]string  `json:"env"`
	VenvPath             string             `json:"venv_path"`
	DataDirs             map[string]string  `json:"data_dirs"`
	BaseWeights          []BlobRef          `json:"base_weights"`
	Refs                 map[string]string  `json:"refs"`
	GPUIDs               []string           `json:"gpu_ids"`
	ResultFiles          []string           `json:"result_files"`
	Artifacts            []ArtifactSpec     `json:"artifacts"`
	StallTimeoutSeconds  int64              `json:"stall_timeout_seconds"`
	UpstreamManifestPath string             `json:"upstream_manifest_path,omitempty"`
	EnvHash              string             `json:"env_hash,omitempty"`
	DatasetRefs          []DatasetRef       `json:"dataset_refs,omitempty"`
	RefBlobs             map[string]BlobRef `json:"ref_blobs,omitempty"`
}

type DispatchRequest struct {
	Spec RunSpec `json:"spec"`
}

type DispatchResponse struct {
	NodeInstanceID string           `json:"node_instance_id"`
	RunID          string           `json:"run_id"`
	Status         domain.RunStatus `json:"status"`
	StateSeq       int64            `json:"state_seq"`
	Accepted       bool             `json:"accepted"`
	AlreadyExisted bool             `json:"already_existed"`
	PID            int              `json:"pid"`
	StartTime      *time.Time       `json:"start_time"`
	EnvPreflight   map[string]any   `json:"env_preflight,omitempty"`
}

type CancelRequest struct {
	TimeoutSeconds int `json:"timeout_seconds"`
}

type CancelResponse struct {
	NodeInstanceID string           `json:"node_instance_id"`
	RunID          string           `json:"run_id"`
	Status         domain.RunStatus `json:"status"`
	StateSeq       int64            `json:"state_seq"`
}

type HostResources struct {
	RAMAvailKnown bool    `json:"ram_avail_known,omitempty"`
	RAMAvailMiB   int64   `json:"ram_avail_mib"`
	RAMTotalMiB   int64   `json:"ram_total_mib"`
	DiskAvailGiB  float64 `json:"disk_avail_gib"`
}

type GPUInfo struct {
	Index               int    `json:"index"`
	UUID                string `json:"uuid"`
	Name                string `json:"name"`
	UtilPercent         int    `json:"util_percent"`
	VRAMUsedMiB         int64  `json:"vram_used_mib"`
	VRAMTotalMiB        int64  `json:"vram_total_mib"`
	ExternalComputePIDs []int  `json:"external_compute_pids"`
}

type WorkerCacheSummary struct {
	TreeHashes []string     `json:"tree_hashes"`
	BlobHashes []string     `json:"blob_hashes"`
	EnvHashes  []string     `json:"env_hashes"`
	Datasets   []DatasetRef `json:"datasets,omitempty"`
}

type WorkerRunReport struct {
	RunID          string               `json:"run_id"`
	Status         domain.RunStatus     `json:"status"`
	StateSeq       int64                `json:"state_seq"`
	PID            int                  `json:"pid"`
	PGID           int                  `json:"pgid"`
	StartTime      *time.Time           `json:"start_time"`
	EndedAt        *time.Time           `json:"ended_at"`
	ExitCode       *int                 `json:"exit_code"`
	TermSignal     string               `json:"term_signal"`
	FailureReason  string               `json:"failure_reason"`
	LogBytes       int64                `json:"log_bytes"`
	LogIdleSeconds float64              `json:"log_idle_seconds"`
	LastLogLine    string               `json:"last_log_line"`
	OutputWarning  string               `json:"output_warning,omitempty"`
	ResultFiles    []string             `json:"result_files"`
	Artifacts      []DiscoveredArtifact `json:"artifacts"`
}

type WorkerToolsInfo struct {
	UVVersion    string `json:"uv_version,omitempty"`
	RsyncVersion string `json:"rsync_version,omitempty"`
}

type WorkerHealthResponse struct {
	Status  string `json:"status"`
	Version string `json:"version,omitempty"`
}

type WorkerHealthReader interface {
	Health(context.Context) (WorkerHealthResponse, error)
}

type WorkerProbe struct {
	NodeInstanceID string             `json:"node_instance_id"`
	ProbedAt       time.Time          `json:"probed_at"`
	Host           HostResources      `json:"host"`
	GPUs           []GPUInfo          `json:"gpus"`
	Cache          WorkerCacheSummary `json:"cache"`
	Runs           []WorkerRunReport  `json:"runs"`
	Version        string             `json:"version,omitempty"`
	Tools          *WorkerToolsInfo   `json:"tools,omitempty"`
}

type AssetState string

const (
	AssetStateAbsent    AssetState = "absent"
	AssetStateBuilding  AssetState = "building"
	AssetStateStaging   AssetState = "staging"
	AssetStateVerifying AssetState = "verifying"
	AssetStateReady     AssetState = "ready"
	AssetStateFailed    AssetState = "failed"
)

type PrepareEnvRequest struct {
	Files domain.EnvFiles `json:"files"`
}

type EnvStatus struct {
	EnvHash   string          `json:"env_hash"`
	State     AssetState      `json:"state"`
	Path      string          `json:"path,omitempty"`
	ErrorKind string          `json:"error_kind,omitempty"`
	Error     string          `json:"error,omitempty"`
	Preflight json.RawMessage `json:"preflight,omitempty"`
}

type CommitDatasetRequest struct {
	ManifestPath string `json:"manifest_path,omitempty"`
	FileCount    int64  `json:"file_count"`
	TotalBytes   int64  `json:"total_bytes"`
}

type DatasetStatus struct {
	Name         string     `json:"name"`
	ManifestHash string     `json:"manifest_hash"`
	State        AssetState `json:"state"`
	Path         string     `json:"path,omitempty"`
	StagingPath  string     `json:"staging_path,omitempty"`
	LinkDest     string     `json:"link_dest,omitempty"`
	ErrorKind    string     `json:"error_kind,omitempty"`
	Error        string     `json:"error,omitempty"`
}

type LogsTailRequest struct {
	TailLines   int    `json:"tail_lines"`
	Grep        string `json:"grep"`
	AfterOffset int64  `json:"after_offset,omitempty"`
}

type LogsTailResponse struct {
	RunID       string           `json:"run_id"`
	Lines       []string         `json:"lines"`
	LineOffsets []int64          `json:"line_offsets,omitempty"`
	TotalBytes  int64            `json:"total_bytes"`
	RunStatus   domain.RunStatus `json:"run_status,omitempty"`
}

type RunOutputsListResponse struct {
	RunID       string   `json:"run_id"`
	Source      string   `json:"source"`
	NonEvidence bool     `json:"non_evidence"`
	Files       []string `json:"files"`
	Truncated   bool     `json:"truncated"`
	Warnings    []string `json:"warnings,omitempty"`
}

type RunOutputTailRequest struct {
	Path      string `json:"path"`
	TailLines int    `json:"tail,omitempty"`
	MaxBytes  int    `json:"max_bytes,omitempty"`
}

type RunOutputTailResponse struct {
	RunID       string `json:"run_id"`
	Source      string `json:"source"`
	NonEvidence bool   `json:"non_evidence"`
	Path        string `json:"path"`
	Content     string `json:"content"`
	Truncated   bool   `json:"truncated"`
	FileSize    int64  `json:"file_size"`
}

type DeleteRunOutputsRequest struct {
	KeepPaths []string `json:"keep_paths,omitempty"`
}

type DeleteRunOutputsResponse struct {
	RunID          string   `json:"run_id"`
	DeletedFiles   int      `json:"deleted_files"`
	ReclaimedBytes int64    `json:"reclaimed_bytes"`
	PreservedPaths []string `json:"preserved_paths,omitempty"`
}

type WorkerHandler interface {
	workerCoreHandler
	RunOutputReader
}

type RunOutputReader interface {
	ListRunOutputs(ctx context.Context, runID string) (RunOutputsListResponse, error)
	TailRunOutput(ctx context.Context, runID string, req RunOutputTailRequest) (RunOutputTailResponse, error)
}

// A handler predating live inspection can still serve the original routes.
type workerCoreHandler interface {
	Probe(ctx context.Context) (WorkerProbe, error)
	Dispatch(ctx context.Context, req DispatchRequest) (DispatchResponse, error)
	Cancel(ctx context.Context, runID string, req CancelRequest) (CancelResponse, error)
	LogsTail(ctx context.Context, runID string, req LogsTailRequest) (LogsTailResponse, error)
	UploadTreeTar(ctx context.Context, treeHash string, r io.Reader) error
	UploadBlob(ctx context.Context, sha256 string, r io.Reader) error
	FetchRunFile(ctx context.Context, runID, relPath string, w io.Writer) error
	DeleteRunOutputs(ctx context.Context, runID string, req DeleteRunOutputsRequest) (DeleteRunOutputsResponse, error)
	PrepareEnv(ctx context.Context, envHash string, req PrepareEnvRequest) (EnvStatus, error)
	EnvStatus(ctx context.Context, envHash string) (EnvStatus, error)
	PrepareDataset(ctx context.Context, name, manifestHash string) (DatasetStatus, error)
	CommitDataset(ctx context.Context, name, manifestHash string, req CommitDatasetRequest) (DatasetStatus, error)
	DeleteDataset(ctx context.Context, name, manifestHash string) error
}
