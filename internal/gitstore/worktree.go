package gitstore

import (
	"context"
	"errors"
	"fmt"
	"os/exec"
	"path/filepath"
	"strings"

	"github.com/ennes323/perilea/internal/domain"
)

// WorktreeIdentity names one worktree and the repository that owns it. Both
// paths are absolute and free of symlinks, so equal GitCommonDir values mean
// the same repository, whichever worktree or subdirectory was named.
type WorktreeIdentity struct {
	WorktreeRoot string
	GitCommonDir string
}

// ResolveWorktree resolves a path inside a main or linked worktree to the
// worktree root and the repository's common Git directory. A missing path, a
// path outside any worktree, or a bare repository is an invalid argument.
func ResolveWorktree(ctx context.Context, path string) (WorktreeIdentity, error) {
	var id WorktreeIdentity
	if path == "" {
		return id, fmt.Errorf("%w: worktree path is required", domain.ErrInvalidArgument)
	}
	dir, err := filepath.Abs(path)
	if err != nil {
		return id, err
	}
	out, err := runGit(sourceCommand(ctx, dir, "rev-parse", "--show-toplevel", "--path-format=absolute", "--git-common-dir"), nil)
	if err != nil {
		if exitCode(err, 128) {
			return id, fmt.Errorf("%w: worktree %q: %w", domain.ErrInvalidArgument, path, err)
		}
		return id, err
	}
	top, common, ok := strings.Cut(gitLine(out), "\n")
	if !ok || top == "" || common == "" {
		return id, fmt.Errorf("unexpected git rev-parse output: %q", out)
	}
	if !filepath.IsAbs(common) {
		common = filepath.Join(dir, common)
	}
	if id.WorktreeRoot, err = filepath.EvalSymlinks(top); err != nil {
		return id, err
	}
	if id.GitCommonDir, err = filepath.EvalSymlinks(common); err != nil {
		return WorktreeIdentity{}, err
	}
	return id, nil
}

// VerifySameRepository resolves candidatePath and accepts it only when it is a
// worktree of the same repository as baseRepoPath. A separate clone of the
// same project has its own common Git directory and is rejected.
func VerifySameRepository(ctx context.Context, baseRepoPath, candidatePath string) (WorktreeIdentity, error) {
	base, err := ResolveWorktree(ctx, baseRepoPath)
	if err != nil {
		return WorktreeIdentity{}, fmt.Errorf("experiment repository: %w", err)
	}
	candidate, err := ResolveWorktree(ctx, candidatePath)
	if err != nil {
		return WorktreeIdentity{}, err
	}
	if candidate.GitCommonDir != base.GitCommonDir {
		return WorktreeIdentity{}, fmt.Errorf("%w: worktree %q belongs to Git repository %q, not %q",
			domain.ErrInvalidArgument, candidatePath, candidate.GitCommonDir, base.GitCommonDir)
	}
	return candidate, nil
}

// checkCommonDir rejects a worktree of another repository than the canonical
// common Git directory that the caller verified. An empty expected value
// skips the check.
func checkCommonDir(worktree WorktreeIdentity, expected string) error {
	if expected != "" && worktree.GitCommonDir != expected {
		return fmt.Errorf("%w: worktree %q belongs to Git repository %q, not %q",
			domain.ErrInvalidArgument, worktree.WorktreeRoot, worktree.GitCommonDir, expected)
	}
	return nil
}

// CopyCommit copies commitOID and the objects that it needs from srcRepo into
// dstRepo. Either path can be the code store, a worktree, or a Git directory.
// The copy adds only objects: it writes no ref and no FETCH_HEAD in either
// repository. When dstRepo already has the commit, nothing runs in srcRepo.
func (s *Store) CopyCommit(ctx context.Context, srcRepo, dstRepo, commitOID string) error {
	if !isObjectID(commitOID) {
		return fmt.Errorf("%w: %q is not a full object ID", domain.ErrInvalidArgument, commitOID)
	}
	if srcRepo == "" || dstRepo == "" {
		return fmt.Errorf("%w: source and destination repositories are required", domain.ErrInvalidArgument)
	}
	src, err := filepath.Abs(srcRepo)
	if err != nil {
		return err
	}
	dst, err := filepath.Abs(dstRepo)
	if err != nil {
		return err
	}
	if _, err := resolve(s.repoCommand(ctx, dst), commitOID, "commit"); err == nil || !errors.Is(err, domain.ErrNotFound) {
		return err
	}
	if _, err := resolve(s.repoCommand(ctx, src), commitOID, "commit"); err != nil {
		return err
	}
	if err := fetchObject(s.repoCommand(ctx, dst), src, commitOID); err != nil {
		return err
	}
	_, err = resolve(s.repoCommand(ctx, dst), commitOID, "commit")
	return err
}

// ResolveCommit resolves ref to a full commit object ID in repoPath first,
// falling back to the code store when repoPath does not hold the ref.
func (s *Store) ResolveCommit(ctx context.Context, repoPath, ref string) (string, error) {
	if ref == "" {
		return "", fmt.Errorf("%w: git ref is required", domain.ErrInvalidArgument)
	}
	if repoPath != "" {
		wt, err := ResolveWorktree(ctx, repoPath)
		if err != nil {
			return "", err
		}
		commit, err := resolve(sourceCommand(ctx, wt.WorktreeRoot), ref, "commit")
		switch {
		case err == nil:
			return commit, nil
		case !errors.Is(err, domain.ErrNotFound):
			return "", err
		}
	}
	return resolve(s.command(ctx), ref, "commit")
}

// repoCommand isolates the code store from user Git configuration, as every
// other code store command does.
func (s *Store) repoCommand(ctx context.Context, repo string) *exec.Cmd {
	if repo == s.barePath {
		return s.command(ctx)
	}
	return sourceCommand(ctx, repo)
}

// fetchObject adds one object and its closure to the repository of cmd.
// Protocol v2 serves any object that the source holds, while protocol v0
// refuses an object that no ref advertises, such as a snapshot commit that only
// a refs/perilea ref or no ref holds. An empty refmap and an object ID refspec
// leave every ref unchanged, even when a configured remote names the source.
func fetchObject(cmd *exec.Cmd, source, object string) error {
	cmd.Args = append(cmd.Args, "-c", "protocol.version=2", "fetch", "--no-tags", "--no-write-fetch-head",
		"--no-auto-maintenance", "--no-recurse-submodules", "--no-prune", "--refmap=", "--", source, object)
	_, err := runGit(cmd, nil)
	return err
}

func isObjectID(oid string) bool {
	if len(oid) != 40 && len(oid) != 64 {
		return false
	}
	for i := 0; i < len(oid); i++ {
		if c := oid[i]; (c < '0' || c > '9') && (c < 'a' || c > 'f') {
			return false
		}
	}
	return true
}
