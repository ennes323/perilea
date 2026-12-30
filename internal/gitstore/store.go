// Package gitstore stores Hub code snapshots in a bare Git repository.
package gitstore

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"

	"github.com/ennes323/perilea/internal/domain"
)

const maxValidatedTrees = 8192

type Store struct {
	barePath         string
	validatedTreesMu sync.RWMutex
	validatedTrees   map[string]struct{}

	// workspaceMu serializes workspace open and close in this process.
	workspaceMu sync.Mutex
	// worktreeUses tracks snapshots and closes by canonical worktree root.
	worktreeUsesMu sync.Mutex
	worktreeUses   map[string]*worktreeUse
	// onSnapshotLocked lets tests hold a snapshot after it registers its worktree.
	onSnapshotLocked func(worktreeRoot string)
	// Tests can change files between inspection and the final Git operation.
	beforeSnapshotAdd     func()
	beforeWorktreeRemoval func()
}

func Open(ctx context.Context, barePath string) (*Store, error) {
	if barePath == "" {
		return nil, fmt.Errorf("%w: bare repository path is required", domain.ErrInvalidArgument)
	}
	abs, err := filepath.Abs(barePath)
	if err != nil {
		return nil, err
	}
	store := &Store{
		barePath:       abs,
		validatedTrees: make(map[string]struct{}),
	}
	if _, err := os.Stat(abs); errors.Is(err, os.ErrNotExist) {
		if _, err := runGit(store.command(ctx, "init", "--bare", "--template="), nil); err != nil {
			return nil, err
		}
	} else if err != nil {
		return nil, err
	}

	out, err := runGit(store.command(ctx, "rev-parse", "--is-bare-repository"), nil)
	if err != nil {
		return nil, err
	}
	if gitLine(out) != "true" {
		return nil, fmt.Errorf("%w: %q is not a bare repository", domain.ErrInvalidArgument, abs)
	}
	if err := ensureInfoAttributes(abs); err != nil {
		return nil, err
	}
	return store, nil
}

const exportInfoAttributes = "* -export-ignore -export-subst\n"

// ensureInfoAttributes disables export-ignore and export-subst in the bare store
// so git archive always exports every file present in the pinned tree hash.
func ensureInfoAttributes(barePath string) error {
	infoDir := filepath.Join(barePath, "info")
	attrPath := filepath.Join(infoDir, "attributes")
	if existing, err := os.ReadFile(attrPath); err == nil && string(existing) == exportInfoAttributes {
		return nil
	}
	if err := os.MkdirAll(infoDir, 0o755); err != nil {
		return err
	}
	tmp, err := os.CreateTemp(infoDir, "attributes-*")
	if err != nil {
		return err
	}
	tmpPath := tmp.Name()
	cleanup := true
	defer func() {
		if cleanup {
			_ = os.Remove(tmpPath)
		}
	}()
	if _, err := io.WriteString(tmp, exportInfoAttributes); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Chmod(0o644); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmpPath, attrPath); err != nil {
		return err
	}
	cleanup = false
	return nil
}

func (s *Store) BarePath() string {
	return s.barePath
}

// WorktreeSourceCommit returns the sole parent of a known worktree snapshot.
// Unborn repositories and unverifiable histories have no proven source.
func (s *Store) WorktreeSourceCommit(ctx context.Context, snapshot string) string {
	out, err := runGit(s.command(ctx, "rev-list", "--parents", "-n", "1", snapshot, "--"), nil)
	fields := strings.Fields(string(out))
	if err != nil || len(fields) != 2 || fields[0] != snapshot {
		return ""
	}
	return fields[1]
}

// CheckVariantRef detects an occupied revision before the ledger write.
// The eventual pin still performs a create-only update to close the race.
func (s *Store) CheckVariantRef(ctx context.Context, ref, commit string) error {
	if err := validateGitRef(ref); err != nil {
		return err
	}
	out, err := runGit(s.command(ctx, "rev-parse", "--verify", "--quiet", "--end-of-options", ref), nil)
	if exitCode(err, 1) {
		return nil
	}
	if err != nil {
		return err
	}
	if existing := gitLine(out); existing != commit {
		return fmt.Errorf("%w: %s already pins %s", domain.ErrConflict, ref, existing)
	}
	return nil
}

// VariantRefRepairError reports per-ref repair problems (conflicts, missing
// snapshot objects, or individual ref pin failures) while distinguishing them
// from fatal repository or context errors.
type VariantRefRepairError struct {
	Err error
}

func (e *VariantRefRepairError) Error() string { return e.Err.Error() }
func (e *VariantRefRepairError) Unwrap() error { return e.Err }

// RepairVariantRefs checks all committed revisions in one ref listing. Missing
// pins use the same create-only update as publication, even after a race.
func (s *Store) RepairVariantRefs(ctx context.Context, revisions []domain.VariantRevision) error {
	if len(revisions) == 0 {
		return nil
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	out, err := runGit(s.command(ctx, "for-each-ref", "--format=%(refname) %(objectname)", "refs/perilea/"), nil)
	if err != nil {
		return err
	}
	refs := make(map[string]string)
	for line := range strings.Lines(string(out)) {
		ref, commit, _ := strings.Cut(strings.TrimSpace(line), " ")
		refs[ref] = commit
	}
	// Ref enumeration alone cannot distinguish a dangling ref from a
	// healthy one. Check commit objects in one process, even for large ledgers.
	var input strings.Builder
	latest := make(map[string]int)
	for _, rev := range revisions {
		latest[rev.VariantID] = max(latest[rev.VariantID], rev.Revision)
		input.WriteString(rev.SnapshotCommit + "\n")
	}
	objects, err := runGit(s.command(ctx, "cat-file", "--batch-check=%(objectname) %(objecttype)"), strings.NewReader(input.String()))
	if err != nil {
		return err
	}
	commits := make(map[string]bool)
	for line := range strings.Lines(string(objects)) {
		if hash, ok := strings.CutSuffix(line, " commit\n"); ok {
			commits[hash] = true
		}
	}
	var problems []error
	for _, rev := range revisions {
		switch {
		case rev.GitRef != domain.VariantGitRef(rev.VariantID, rev.Revision):
			problems = append(problems, fmt.Errorf("%w: unexpected variant ref %q", domain.ErrConflict, rev.GitRef))
		case !commits[rev.SnapshotCommit]:
			problems = append(problems, fmt.Errorf("%w: %s missing snapshot commit %s", domain.ErrNotFound, rev.GitRef, rev.SnapshotCommit))
		case refs[rev.GitRef] != "" && refs[rev.GitRef] != rev.SnapshotCommit:
			problems = append(problems, fmt.Errorf("%w: %s already pins %s, expected %s", domain.ErrConflict, rev.GitRef, refs[rev.GitRef], rev.SnapshotCommit))
		case refs[rev.GitRef] == "":
			if err := s.pin(ctx, rev.GitRef, rev.SnapshotCommit); err != nil {
				if ctx.Err() != nil {
					return ctx.Err()
				}
				problems = append(problems, fmt.Errorf("repair variant ref %s: %w", rev.GitRef, err))
			}
		}
	}
	for id, n := range latest {
		if next := domain.VariantGitRef(id, n+1); refs[next] != "" {
			problems = append(problems, fmt.Errorf("%w: %s already pins %s without a ledger revision", domain.ErrConflict, next, refs[next]))
		}
	}
	if len(problems) > 0 {
		return &VariantRefRepairError{Err: errors.Join(problems...)}
	}
	// Called at startup or under the publication barrier. Only discard
	// temporary pins whose objects are now held by permanent revisions.
	var staged []string
	for ref, commit := range refs {
		if strings.HasPrefix(ref, "refs/perilea/staging/") && commits[commit] {
			staged = append(staged, ref)
		}
	}
	if err := s.DeleteRefs(ctx, staged); err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		slog.Warn("cleanup temporary staging refs failed during variant repair", "count", len(staged), "error", err)
	}
	return nil
}

// BackupBundle writes a self-contained Git bundle of all refs in the bare code store.
// When the store has no refs yet, it writes no file and returns hasRefs=false.
func (s *Store) BackupBundle(ctx context.Context, dstPath string) (bool, error) {
	if dstPath == "" {
		return false, fmt.Errorf("%w: bundle destination path is required", domain.ErrInvalidArgument)
	}
	abs, err := filepath.Abs(dstPath)
	if err != nil {
		return false, fmt.Errorf("resolve bundle destination: %w", err)
	}
	refs, err := runGit(s.command(ctx, "for-each-ref", "--format=%(refname)"), nil)
	if err != nil {
		return false, fmt.Errorf("list code store refs: %w", err)
	}
	if len(bytes.TrimSpace(refs)) == 0 {
		return false, nil
	}
	if err := os.MkdirAll(filepath.Dir(abs), 0o755); err != nil {
		return false, fmt.Errorf("create bundle directory: %w", err)
	}
	tmp, err := os.CreateTemp(filepath.Dir(abs), ".bundle-*")
	if err != nil {
		return false, fmt.Errorf("create temporary bundle: %w", err)
	}
	// Stream to our open file so even an interrupted Git process leaves no
	// destination lock or partial bundle for another backup to clean up.
	cmd := s.command(ctx, "bundle", "create", "-", "--all")
	cmd.Stdout = tmp
	err = streamGit(cmd)
	if closeErr := tmp.Close(); err == nil {
		err = closeErr
	}
	if err == nil {
		err = os.Rename(tmp.Name(), abs)
	}
	if err != nil {
		_ = os.Remove(tmp.Name())
		return false, fmt.Errorf("create code store bundle: %w", err)
	}
	return true, nil
}

func (s *Store) isTreeValidated(tree string) bool {
	s.validatedTreesMu.RLock()
	_, ok := s.validatedTrees[tree]
	s.validatedTreesMu.RUnlock()
	return ok
}

func (s *Store) markTreeValidated(tree string) {
	if tree == "" {
		return
	}
	s.validatedTreesMu.Lock()
	if s.validatedTrees == nil || len(s.validatedTrees) >= maxValidatedTrees {
		s.validatedTrees = make(map[string]struct{})
	}
	s.validatedTrees[tree] = struct{}{}
	s.validatedTreesMu.Unlock()
}

// Every invocation binds its own repository and index, including when the
// process inherited Git environment variables from a caller or hook.
func gitCommand(ctx context.Context, args ...string) *exec.Cmd {
	args = append([]string{"-c", "core.fsmonitor=false"}, args...)
	cmd := exec.CommandContext(ctx, "git", args...)
	for _, entry := range os.Environ() {
		if strings.HasPrefix(entry, "GIT_") {
			continue
		}
		cmd.Env = append(cmd.Env, entry)
	}
	cmd.Env = append(cmd.Env, "GIT_OPTIONAL_LOCKS=0", "GIT_NO_LAZY_FETCH=1", "GIT_TERMINAL_PROMPT=0")
	return cmd
}

func (s *Store) command(ctx context.Context, args ...string) *exec.Cmd {
	prefix := []string{"-c", "core.attributesFile=" + os.DevNull, "--git-dir=" + s.barePath}
	cmd := gitCommand(ctx, append(prefix, args...)...)
	cmd.Env = append(cmd.Env, "GIT_CONFIG_NOSYSTEM=1", "GIT_CONFIG_GLOBAL="+os.DevNull, "GIT_ATTR_NOSYSTEM=1")
	return cmd
}

func sourceCommand(ctx context.Context, repoPath string, args ...string) *exec.Cmd {
	return gitCommand(ctx, append([]string{"-C", repoPath}, args...)...)
}

func runGit(cmd *exec.Cmd, input io.Reader) ([]byte, error) {
	cmd.Stdin = input
	var out bytes.Buffer
	cmd.Stdout = &out
	err := streamGit(cmd)
	return out.Bytes(), err
}

func streamGit(cmd *exec.Cmd) error {
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		return formatGitError(cmd, err, &stderr)
	}
	return nil
}

func waitGit(cmd *exec.Cmd, stderr *bytes.Buffer) error {
	if err := cmd.Wait(); err != nil {
		return formatGitError(cmd, err, stderr)
	}
	return nil
}

func formatGitError(cmd *exec.Cmd, err error, stderr *bytes.Buffer) error {
	detail := strings.TrimSpace(stderr.String())
	if detail != "" {
		return fmt.Errorf("%s: %w: %s", cmd.Args[0], err, detail)
	}
	return fmt.Errorf("%s: %w", cmd.Args[0], err)
}

func gitLine(out []byte) string {
	return strings.TrimSuffix(string(out), "\n")
}

func exitCode(err error, code int) bool {
	var exit *exec.ExitError
	return errors.As(err, &exit) && exit.ExitCode() == code
}

func resolve(cmd *exec.Cmd, ref string, want string) (string, error) {
	if ref == "" {
		return "", fmt.Errorf("%w: ref is required", domain.ErrInvalidArgument)
	}
	cmd.Args = append(cmd.Args, "rev-parse", "--verify", "--quiet", "--end-of-options", ref+"^{"+want+"}")
	out, err := runGit(cmd, nil)
	if exitCode(err, 1) {
		return "", fmt.Errorf("%w: %s", domain.ErrNotFound, ref)
	}
	return gitLine(out), err
}

func validateGitRef(ref string) error {
	if !strings.HasPrefix(ref, "refs/perilea/") {
		return fmt.Errorf("%w: %q must be under refs/perilea/", domain.ErrInvalidArgument, ref)
	}
	if !isValidGitRefFormat(ref) {
		return fmt.Errorf("%w: invalid Git ref %q", domain.ErrInvalidArgument, ref)
	}
	return nil
}

// isValidGitRefFormat implements Git's check-ref-format rules (refs.c) without
// spawning a subprocess.
func isValidGitRefFormat(ref string) bool {
	if ref == "" || ref == "@" || ref[0] == '/' || ref[len(ref)-1] == '/' || ref[len(ref)-1] == '.' {
		return false
	}
	hasSlash := false
	componentStart := 0
	var prev byte
	for i := 0; i < len(ref); i++ {
		b := ref[i]
		if b <= 0x20 || b == 0x7f {
			return false
		}
		switch b {
		case '~', '^', ':', '?', '*', '[', '\\':
			return false
		case '/':
			hasSlash = true
			if i == componentStart {
				return false
			}
			comp := ref[componentStart:i]
			if comp[0] == '.' || strings.HasSuffix(comp, ".lock") {
				return false
			}
			componentStart = i + 1
		case '.':
			if prev == '.' {
				return false
			}
		case '{':
			if prev == '@' {
				return false
			}
		}
		prev = b
	}
	if !hasSlash || componentStart >= len(ref) {
		return false
	}
	lastComp := ref[componentStart:]
	if lastComp[0] == '.' || strings.HasSuffix(lastComp, ".lock") {
		return false
	}
	return true
}

func validateDeletableRef(ref string) error {
	if !strings.HasPrefix(ref, "refs/perilea/smoke/") && !strings.HasPrefix(ref, "refs/perilea/staging/") {
		return fmt.Errorf("%w: refusing to delete non-temporary ref %q", domain.ErrInvalidArgument, ref)
	}
	return validateGitRef(ref)
}

// DeleteRef removes a temporary smoke or staging ref without following symbolic refs.
func (s *Store) DeleteRef(ctx context.Context, ref string) error {
	return s.DeleteRefs(ctx, []string{ref})
}

// DeleteRefs removes temporary smoke or staging refs in a single batched
// git update-ref transaction without following symbolic refs. Every ref is
// validated against the temporary-ref allowlist before any ref is deleted.
func (s *Store) DeleteRefs(ctx context.Context, refs []string) error {
	if len(refs) == 0 {
		return nil
	}
	unique := make([]string, 0, len(refs))
	seen := make(map[string]struct{}, len(refs))
	for _, ref := range refs {
		if err := validateDeletableRef(ref); err != nil {
			return err
		}
		if _, dup := seen[ref]; dup {
			continue
		}
		seen[ref] = struct{}{}
		unique = append(unique, ref)
	}
	if err := s.deleteRefsBatch(ctx, unique); err == nil {
		return nil
	} else {
		// Git rejects a ref lock when a missing ref shares a D/F ancestor or
		// descendant with an existing ref. Fall back to deleting only refs
		// that currently exist under the temporary namespaces.
		existingOut, lookupErr := runGit(s.command(ctx, "for-each-ref", "--format=%(refname)",
			"refs/perilea/smoke", "refs/perilea/staging"), nil)
		if lookupErr != nil {
			return err
		}
		existing := make(map[string]struct{})
		for line := range strings.SplitSeq(strings.TrimSuffix(string(existingOut), "\n"), "\n") {
			if line != "" {
				existing[line] = struct{}{}
			}
		}
		present := make([]string, 0, len(unique))
		for _, ref := range unique {
			if _, ok := existing[ref]; ok {
				present = append(present, ref)
			}
		}
		if len(present) == 0 {
			return nil
		}
		return s.deleteRefsBatch(ctx, present)
	}
}

func (s *Store) deleteRefsBatch(ctx context.Context, refs []string) error {
	var stdin bytes.Buffer
	for _, ref := range refs {
		stdin.WriteString("delete ")
		stdin.WriteString(ref)
		stdin.WriteString("\x00\x00")
	}
	_, err := runGit(s.command(ctx, "update-ref", "--no-deref", "--stdin", "-z"), &stdin)
	return err
}

// Repack packs newly reachable loose objects into packfiles without pruning
// unreferenced objects that may belong to concurrent in-flight snapshots.
func (s *Store) Repack(ctx context.Context) error {
	_, err := runGit(s.command(ctx, "repack", "-d", "-q"), nil)
	return err
}

func (s *Store) ensureCommitTree(ctx context.Context, source, ref, commit string) (string, bool, error) {
	tree, err := resolve(s.command(ctx), commit, "tree")
	if err == nil {
		return tree, false, nil
	}
	if !errors.Is(err, domain.ErrNotFound) || source == "" {
		return "", false, err
	}
	if err := s.fetch(ctx, source, ref); err != nil {
		return "", false, err
	}
	tree, err = resolve(s.command(ctx), commit, "tree")
	return tree, true, err
}

func (s *Store) fetch(ctx context.Context, source, commit string) error {
	// A missing ref update leaves only unpinned objects in the store.
	return fetchObject(s.command(ctx), source, commit)
}

func (s *Store) pin(ctx context.Context, ref, commit string) error {
	// An empty old value asks Git to create the ref atomically.
	_, err := runGit(s.command(ctx, "update-ref", "--no-deref", ref, commit, ""), nil)
	if err == nil {
		return nil
	}
	if existing, lookupErr := resolve(s.command(ctx), ref, "commit"); lookupErr == nil {
		if existing == commit {
			return nil
		}
		return fmt.Errorf("%w: %s already pins %s", domain.ErrConflict, ref, existing)
	}
	return err
}

// SnapshotRef preserves the original commit, including its message and history.
// With repoPath, the ref resolves in that worktree first and in the code store
// second, and SourceWorktree names the worktree only when the ref resolved there.
func (s *Store) SnapshotRef(ctx context.Context, repoPath, sourceRef, targetGitRef string) (domain.SnapshotResult, error) {
	return s.SnapshotRefInRepo(ctx, "", repoPath, sourceRef, targetGitRef)
}

// SnapshotRefInRepo is SnapshotRef that also requires a non-empty
// expectedCommonDir to be the common Git directory of repoPath once the
// snapshot holds that worktree, so a path that changed repository after the
// caller verified it is rejected.
func (s *Store) SnapshotRefInRepo(ctx context.Context, expectedCommonDir, repoPath, sourceRef, targetGitRef string) (domain.SnapshotResult, error) {
	var result domain.SnapshotResult
	if err := validateGitRef(targetGitRef); err != nil {
		return result, err
	}

	var (
		source string
		commit string
		err    error
	)
	bare := repoPath != "" && expectedCommonDir == "" && isBareRepository(ctx, repoPath)
	if bare {
		// A bare experiment repository has no worktree. Resolve the ref in it, as before worktree support.
		commit, err = resolve(sourceCommand(ctx, repoPath), sourceRef, "commit")
		switch {
		case err == nil:
			source = repoPath
		case !errors.Is(err, domain.ErrNotFound):
			return result, err
		}
	} else if repoPath != "" {
		worktree, err := ResolveWorktree(ctx, repoPath)
		if err != nil {
			return result, err
		}
		release, err := s.beginSnapshot(worktree.WorktreeRoot)
		if err != nil {
			return result, err
		}
		defer release()
		rechecked, err := ResolveWorktree(ctx, worktree.WorktreeRoot)
		if err != nil {
			return result, err
		}
		if rechecked.WorktreeRoot != worktree.WorktreeRoot {
			return result, fmt.Errorf("%w: worktree %q changed root during snapshot", domain.ErrInvalidArgument, repoPath)
		}
		if err := checkCommonDir(rechecked, expectedCommonDir); err != nil {
			return result, err
		}
		commit, err = resolve(sourceCommand(ctx, worktree.WorktreeRoot), sourceRef, "commit")
		switch {
		case err == nil:
			source = worktree.WorktreeRoot
		case !errors.Is(err, domain.ErrNotFound):
			return result, err
		}
	}
	if source == "" {
		commit, err = resolve(s.command(ctx), sourceRef, "commit")
		if err != nil {
			return result, err
		}
	}
	tree, fetched, err := s.ensureCommitTree(ctx, source, commit, commit)
	if err != nil {
		return result, err
	}
	if err := s.checkTreeGuards(ctx, tree); err != nil {
		var guardErr *domain.SnapshotGuardError
		if source != "" && !fetched && !errors.As(err, &guardErr) {
			if fetchErr := s.fetch(ctx, source, commit); fetchErr == nil {
				if refreshedTree, resolveErr := resolve(s.command(ctx), commit, "tree"); resolveErr == nil {
					tree = refreshedTree
					err = s.checkTreeGuards(ctx, tree)
				}
			}
		}
		if err != nil {
			return result, err
		}
	}
	if err := s.pin(ctx, targetGitRef, commit); err != nil {
		return result, err
	}
	if bare {
		source = ""
	}
	return domain.SnapshotResult{
		SnapshotCommit: commit,
		CodeTreeHash:   tree,
		GitRef:         targetGitRef,
		SourceWorktree: source,
		SourceCommit:   commit,
	}, nil
}

func isBareRepository(ctx context.Context, path string) bool {
	out, err := runGit(sourceCommand(ctx, path, "rev-parse", "--is-bare-repository"), nil)
	return err == nil && gitLine(out) == "true"
}

func (s *Store) resolveTreePair(ctx context.Context, fromRef, toRef string) (string, string, error) {
	if fromRef == "" || toRef == "" {
		return "", "", fmt.Errorf("%w: ref is required", domain.ErrInvalidArgument)
	}
	if fromRef == toRef {
		tree, err := resolve(s.command(ctx), fromRef, "tree")
		return tree, tree, err
	}
	var (
		fromTree, toTree string
		fromErr, toErr   error
		wg               sync.WaitGroup
	)
	wg.Add(1)
	go func() {
		defer wg.Done()
		toTree, toErr = resolve(s.command(ctx), toRef, "tree")
	}()
	fromTree, fromErr = resolve(s.command(ctx), fromRef, "tree")
	wg.Wait()
	if fromErr != nil {
		return "", "", fromErr
	}
	if toErr != nil {
		return "", "", toErr
	}
	return fromTree, toTree, nil
}

// DiffStat returns the git diff --stat output between two refs or trees,
// skipping git diff when both resolve to the same tree.
func (s *Store) DiffStat(ctx context.Context, fromRef, toRef string) (string, error) {
	fromTree, toTree, err := s.resolveTreePair(ctx, fromRef, toRef)
	if err != nil {
		return "", err
	}
	if fromTree == toTree {
		return "", nil
	}
	return s.diffStat(ctx, fromTree, toTree)
}

func (s *Store) Diff(ctx context.Context, fromRef, toRef string) (domain.DiffResult, error) {
	var result domain.DiffResult
	fromTree, toTree, err := s.resolveTreePair(ctx, fromRef, toRef)
	if err != nil {
		return result, err
	}
	if fromTree == toTree {
		return domain.DiffResult{FromRef: fromRef, ToRef: toRef}, nil
	}

	diffCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	var (
		patch    []byte
		stat     string
		firstErr error
		errOnce  sync.Once
		wg       sync.WaitGroup
	)
	recordErr := func(err error) {
		if err != nil {
			errOnce.Do(func() {
				firstErr = err
				cancel()
			})
		}
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		var statErr error
		stat, statErr = s.diffStat(diffCtx, fromTree, toTree)
		recordErr(statErr)
	}()
	var patchErr error
	patch, patchErr = runGit(s.command(diffCtx, "diff", "--no-ext-diff", "--no-textconv", fromTree, toTree, "--"), nil)
	recordErr(patchErr)
	wg.Wait()
	if firstErr != nil {
		return result, firstErr
	}
	return domain.DiffResult{FromRef: fromRef, ToRef: toRef, Patch: string(patch), Stat: stat}, nil
}

func (s *Store) diffStat(ctx context.Context, from, to string) (string, error) {
	out, err := runGit(s.command(ctx, "diff", "--stat", "--no-ext-diff", "--no-textconv", from, to, "--"), nil)
	return string(out), err
}
