package domain

// GCAction describes the disposition of one GC candidate.
type GCAction string

const (
	GCActionDeleted   GCAction = "deleted"
	GCActionWouldDel  GCAction = "would_delete"
	GCActionProtected GCAction = "protected"
	GCActionFailed    GCAction = "failed"
)

func (a GCAction) Valid() bool {
	return a == GCActionDeleted || a == GCActionWouldDel || a == GCActionProtected || a == GCActionFailed
}

// GCItem records one artifact location, smoke ref, or run output evaluated by GC.
type GCItem struct {
	NodeID       string   `json:"node_id,omitempty"`
	DeletedFiles int      `json:"deleted_files,omitempty"`
	Kind         string   `json:"kind"`
	RunID        string   `json:"run_id,omitempty"`
	ArtifactID   string   `json:"artifact_id,omitempty"`
	LocationID   string   `json:"location_id,omitempty"`
	Name         string   `json:"name,omitempty"`
	Path         string   `json:"path,omitempty"`
	GitRef       string   `json:"git_ref,omitempty"`
	SizeBytes    int64    `json:"size_bytes,omitempty"`
	Action       GCAction `json:"action"`
	Reason       string   `json:"reason,omitempty"`
}

// GCReport summarizes a manual or dry-run garbage collection pass.
type GCReport struct {
	ReclaimableBytes int64    `json:"reclaimable_bytes,omitempty"`
	DryRun           bool     `json:"dry_run"`
	DeletedCount     int      `json:"deleted_count"`
	ProtectedCount   int      `json:"protected_count"`
	FailedCount      int      `json:"failed_count"`
	ReclaimedBytes   int64    `json:"reclaimed_bytes"`
	DeletedRefs      []string `json:"deleted_refs,omitempty"`
	Items            []GCItem `json:"items,omitempty"`
}
