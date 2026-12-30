package domain

import (
	"path"
	"strings"
)

type PlanStatus string

const (
	PlanStatusActive    PlanStatus = "active"
	PlanStatusPaused    PlanStatus = "paused"
	PlanStatusCompleted PlanStatus = "completed"
	PlanStatusFailed    PlanStatus = "failed"
	PlanStatusCancelled PlanStatus = "cancelled"
)

func (s PlanStatus) Valid() bool {
	switch s {
	case PlanStatusActive, PlanStatusPaused, PlanStatusCompleted, PlanStatusFailed, PlanStatusCancelled:
		return true
	}
	return false
}

type NodeMode string

const (
	NodeModeLocal      NodeMode = "local"
	NodeModePersistent NodeMode = "persistent"
	NodeModeEphemeral  NodeMode = "ephemeral"
)

func (m NodeMode) Valid() bool {
	return m == NodeModeLocal || m == NodeModePersistent || m == NodeModeEphemeral
}

func (m NodeMode) IsRemote() bool {
	return m == NodeModePersistent || m == NodeModeEphemeral
}

type NodeStatus string

const (
	NodeStatusOnline   NodeStatus = "online"
	NodeStatusDegraded NodeStatus = "degraded"
	NodeStatusOffline  NodeStatus = "offline"
	NodeStatusDraining NodeStatus = "draining"
	NodeStatusRetired  NodeStatus = "retired"
)

func (s NodeStatus) Valid() bool {
	switch s {
	case NodeStatusOnline, NodeStatusDegraded, NodeStatusOffline, NodeStatusDraining, NodeStatusRetired:
		return true
	}
	return false
}

type RunScope string

const (
	RunScopeMatrix  RunScope = "matrix"
	RunScopePlan    RunScope = "plan"
	RunScopeScratch RunScope = "scratch"
)

func (s RunScope) Valid() bool {
	return s == RunScopeMatrix || s == RunScopePlan || s == RunScopeScratch
}

type RunStatus string

const (
	RunStatusQueued RunStatus = "queued"
	// RunStatusBlocked is a read-only legacy run status.
	RunStatusBlocked   RunStatus = "blocked"
	RunStatusAssigned  RunStatus = "assigned"
	RunStatusPreparing RunStatus = "preparing"
	RunStatusRunning   RunStatus = "running"
	RunStatusSucceeded RunStatus = "succeeded"
	RunStatusFailed    RunStatus = "failed"
	RunStatusCancelled RunStatus = "cancelled"
	RunStatusLost      RunStatus = "lost"
)

func (s RunStatus) Valid() bool {
	switch s {
	case RunStatusQueued, RunStatusAssigned, RunStatusPreparing, RunStatusRunning:
		return true
	}
	return s.IsTerminal()
}

func (s RunStatus) IsTerminal() bool {
	switch s {
	case RunStatusBlocked, RunStatusSucceeded, RunStatusFailed, RunStatusCancelled, RunStatusLost:
		return true
	}
	return false
}

type HealthFlag string

const (
	HealthFlagStalled          HealthFlag = "stalled"
	HealthFlagDetached         HealthFlag = "detached"
	HealthFlagResourcePressure HealthFlag = "resource_pressure"
	HealthFlagOOMSuspected     HealthFlag = "oom_suspected"
)

func (f HealthFlag) Valid() bool {
	switch f {
	case HealthFlagStalled, HealthFlagDetached, HealthFlagResourcePressure, HealthFlagOOMSuspected:
		return true
	}
	return false
}

type PlanSlotScope string

const (
	PlanSlotScopeMatrix PlanSlotScope = "matrix"
	PlanSlotScopePlan   PlanSlotScope = "plan"
)

func (s PlanSlotScope) Valid() bool {
	return s == PlanSlotScopeMatrix || s == PlanSlotScopePlan
}

type PlanSlotStatus string

const (
	PlanSlotStatusPending   PlanSlotStatus = "pending"
	PlanSlotStatusActive    PlanSlotStatus = "active"
	PlanSlotStatusSucceeded PlanSlotStatus = "succeeded"
	PlanSlotStatusFailed    PlanSlotStatus = "failed"
	PlanSlotStatusBlocked   PlanSlotStatus = "blocked"
	PlanSlotStatusCancelled PlanSlotStatus = "cancelled"
)

func (s PlanSlotStatus) Valid() bool {
	switch s {
	case PlanSlotStatusPending, PlanSlotStatusActive, PlanSlotStatusSucceeded, PlanSlotStatusFailed,
		PlanSlotStatusBlocked, PlanSlotStatusCancelled:
		return true
	}
	return false
}

type ArtifactLocationKind string

const (
	ArtifactLocationKindHub    ArtifactLocationKind = "hub"
	ArtifactLocationKindWorker ArtifactLocationKind = "worker"
)

func (k ArtifactLocationKind) Valid() bool {
	return k == ArtifactLocationKindHub || k == ArtifactLocationKindWorker
}

type ArtifactLocationState string

const (
	ArtifactLocationStatePresent  ArtifactLocationState = "present"
	ArtifactLocationStateDeleting ArtifactLocationState = "deleting"
	ArtifactLocationStateDeleted  ArtifactLocationState = "deleted"
)

func (s ArtifactLocationState) Valid() bool {
	return s == ArtifactLocationStatePresent || s == ArtifactLocationStateDeleting || s == ArtifactLocationStateDeleted
}

type ArtifactPullPolicy string

const (
	ArtifactPullPolicyBest   ArtifactPullPolicy = "pull_best"
	ArtifactPullPolicyAll    ArtifactPullPolicy = "pull_all"
	ArtifactPullPolicyPinned ArtifactPullPolicy = "pull_pinned"
	ArtifactPullPolicyNone   ArtifactPullPolicy = "none"
)

func (p ArtifactPullPolicy) Valid() bool {
	switch p {
	case ArtifactPullPolicyBest, ArtifactPullPolicyAll, ArtifactPullPolicyPinned, ArtifactPullPolicyNone:
		return true
	}
	return false
}

func (p ArtifactPullPolicy) Effective() ArtifactPullPolicy {
	if p == "" {
		return ArtifactPullPolicyBest
	}
	return p
}

func (p ArtifactPullPolicy) MatchesArtifact(name string, pinned bool) bool {
	switch p {
	case ArtifactPullPolicyAll:
		return true
	case ArtifactPullPolicyPinned:
		return pinned
	case ArtifactPullPolicyBest:
		return pinned || strings.Contains(strings.ToLower(path.Base(name)), "best")
	default:
		return false
	}
}

type GPUPackingPolicy string

const (
	GPUPackingPolicyAuto   GPUPackingPolicy = "auto"
	GPUPackingPolicySpread GPUPackingPolicy = "spread"
	GPUPackingPolicyPack   GPUPackingPolicy = "pack"
)

func (p GPUPackingPolicy) Valid() bool {
	return p == GPUPackingPolicyAuto || p == GPUPackingPolicySpread || p == GPUPackingPolicyPack
}

func (p GPUPackingPolicy) Effective() GPUPackingPolicy {
	if p == "" {
		return GPUPackingPolicyAuto
	}
	return p
}
