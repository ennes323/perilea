package domain

import "errors"

var (
	ErrNotFound               = errors.New("not found")
	ErrConflict               = errors.New("conflict")
	ErrInvalidArgument        = errors.New("invalid argument")
	ErrPrecondition           = errors.New("failed precondition")
	ErrDirtyWorktree          = errors.New("dirty worktree")
	ErrSnapshotGuard          = errors.New("snapshot guard")
	ErrUntrackedFileTooLarge  = errors.New("untracked file too large")
	ErrUntrackedTotalTooLarge = errors.New("total untracked size too large")
	ErrSubmoduleUnsupported   = errors.New("submodule unsupported")
	ErrLFSPointerUnsupported  = errors.New("Git LFS pointer unsupported")
	ErrSymlinkEscapesRepo     = errors.New("symlink escapes repository")
)

type SnapshotGuardError struct {
	Kind   error
	Path   string
	Detail string
}

func (e *SnapshotGuardError) Error() string {
	message := ErrSnapshotGuard.Error()
	if e.Kind != nil {
		message += ": " + e.Kind.Error()
	}
	if e.Path != "" {
		message += ": " + e.Path
	}
	if e.Detail != "" {
		message += ": " + e.Detail
	}
	return message
}

func (e *SnapshotGuardError) Unwrap() []error {
	if e.Kind == nil {
		return []error{ErrSnapshotGuard}
	}
	return []error{ErrSnapshotGuard, e.Kind}
}
