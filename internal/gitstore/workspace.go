package gitstore

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"unicode"

	"github.com/ennes323/perilea/internal/domain"
)

const (
	workspaceLockPrefix = "perilea:"
	workspaceRootName   = ".perilea-worktrees"
	accessWriteOK       = 0x2 // W_OK in access(2)
)

// WorktreeRecord describes one Perilea workspace as Git worktree metadata
// records it. Missing means that the worktree directory is absent, for example
// on an unmounted volume; Dirty is false for a missing worktree.
type WorktreeRecord struct {
	ExperimentName string
	VariantName    string
	Path           string
	HeadCommit     string
	Locked         bool
	LockReason     string
	Dirty          bool
	Missing        bool
}

// WorktreeOpenOptions selects the repository, the variant, and the commit of
// a new workspace. An empty CommitOID selects the HEAD commit of the main
// worktree. An empty Dir selects the default workspace location.
type WorktreeOpenOptions struct {
	RepoPath       string
	ExperimentName string
	VariantName    string
	CommitOID      string
	Dir            string
}

// WorktreeCloseOptions selects the workspace to remove and the losses that the
// caller accepts. CheckSafe runs after the close excludes new snapshots of the
// worktree and before any check that reads it; an error refuses the close.
type WorktreeCloseOptions struct {
	RepoPath       string
	ExperimentName string
	VariantName    string
	DiscardDirty   bool
	DiscardIgnored bool
	CheckSafe      func(worktreeRoot string) error
}

// WorkspaceLockReason returns the Git worktree lock reason that marks a
// Perilea workspace.
func WorkspaceLockReason(expName, varName string) string {
	return workspaceLockPrefix + expName + "/" + varName
}

// ParseWorkspaceLockReason returns the experiment and variant names of a
// Perilea lock reason. ok is false for any other reason.
func ParseWorkspaceLockReason(reason string) (expName, varName string, ok bool) {
	rest, ok := strings.CutPrefix(reason, workspaceLockPrefix)
	if !ok {
		return "", "", false
	}
	expName, varName, ok = strings.Cut(rest, "/")
	if !ok || validateWorkspaceName("experiment", expName) != nil || validateWorkspaceName("variant", varName) != nil {
		return "", "", false
	}
	return expName, varName, true
}

// Control characters are rejected because Git worktree metadata prints paths
// one per line. Surrounding whitespace is rejected because Git trims it from
// a lock reason that it reads back.
func validateWorkspaceName(kind, name string) error {
	if name == "" || name[0] == '.' || name[0] == '-' || strings.TrimSpace(name) != name ||
		strings.ContainsAny(name, `/\`) || strings.ContainsFunc(name, unicode.IsControl) {
		return fmt.Errorf("%w: %s name %q cannot be a workspace path component", domain.ErrInvalidArgument, kind, name)
	}
	return nil
}

type gitWorktree struct {
	path       string
	head       string
	bare       bool
	locked     bool
	lockReason string
}

type workspaceRepo struct {
	mainRoot  string
	commonDir string
	worktrees []gitWorktree
}

func (r workspaceRepo) workspace(wt gitWorktree) (expName, varName string, ok bool) {
	if !wt.locked {
		return "", "", false
	}
	return ParseWorkspaceLockReason(wt.lockReason)
}

// loadWorkspaceRepo reads the worktrees of the repository that contains
// repoPath. Git lists the main worktree first.
func loadWorkspaceRepo(ctx context.Context, repoPath string) (workspaceRepo, error) {
	var repo workspaceRepo
	id, err := ResolveWorktree(ctx, repoPath)
	if err != nil {
		return repo, err
	}
	repo.commonDir = id.GitCommonDir
	out, err := runGit(sourceCommand(ctx, id.WorktreeRoot, "worktree", "list", "--porcelain"), nil)
	if err != nil {
		return repo, err
	}
	if repo.worktrees, err = parseWorktreePorcelain(out); err != nil {
		return repo, err
	}
	if repo.mainRoot, err = filepath.EvalSymlinks(repo.worktrees[0].path); err != nil {
		return repo, fmt.Errorf("main worktree: %w", err)
	}
	return repo, nil
}

// parseWorktreePorcelain reads git worktree list --porcelain output. Without
// -z, which Git 2.34 lacks, a path with a newline could forge a record, so any
// record that is not exactly one worktree line followed by known attributes
// fails the whole read.
func parseWorktreePorcelain(out []byte) ([]gitWorktree, error) {
	var (
		worktrees []gitWorktree
		current   *gitWorktree
		seen      map[string]bool
	)
	malformed := func(line string) error {
		return fmt.Errorf("unexpected git worktree list line %q", line)
	}
	finish := func() error {
		if current != nil {
			if !current.bare && current.head == "" {
				return fmt.Errorf("git worktree list record for %q has no HEAD", current.path)
			}
			worktrees = append(worktrees, *current)
			current = nil
		}
		return nil
	}
	for line := range strings.SplitSeq(string(out), "\n") {
		if line == "" {
			if err := finish(); err != nil {
				return nil, err
			}
			continue
		}
		key, value, hasValue := strings.Cut(line, " ")
		if current == nil {
			if key != "worktree" || !filepath.IsAbs(value) {
				return nil, malformed(line)
			}
			current, seen = &gitWorktree{path: value}, map[string]bool{}
			continue
		}
		if seen[key] {
			return nil, malformed(line)
		}
		seen[key] = true
		switch key {
		case "HEAD":
			if current.bare || !isObjectID(value) {
				return nil, malformed(line)
			}
			current.head = value
		case "branch":
			if current.bare || seen["detached"] || !hasValue || value == "" {
				return nil, malformed(line)
			}
		case "detached":
			if current.bare || seen["branch"] || hasValue {
				return nil, malformed(line)
			}
		case "bare":
			if hasValue || seen["HEAD"] || seen["branch"] || seen["detached"] || seen["locked"] {
				return nil, malformed(line)
			}
			current.bare = true
		case "locked":
			if current.bare || !seen["HEAD"] {
				return nil, malformed(line)
			}
			current.locked = true
			// Git C-quotes a reason with control or non-ASCII bytes.
			if strings.HasPrefix(value, `"`) {
				reason, err := strconv.Unquote(value)
				if err != nil {
					return nil, malformed(line)
				}
				value = reason
			}
			current.lockReason = value
		case "prunable":
		default:
			return nil, malformed(line)
		}
	}
	if err := finish(); err != nil {
		return nil, err
	}
	if len(worktrees) == 0 {
		return nil, errors.New("git worktree list returned no worktrees")
	}
	return worktrees, nil
}

// ListWorktrees returns the Perilea workspaces of the repository that contains
// repoPath. It reads only Git worktree metadata.
func (s *Store) ListWorktrees(ctx context.Context, repoPath string) ([]WorktreeRecord, error) {
	repo, err := loadWorkspaceRepo(ctx, repoPath)
	if err != nil {
		return nil, err
	}
	records := []WorktreeRecord{}
	for _, wt := range repo.worktrees {
		expName, varName, ok := repo.workspace(wt)
		if !ok {
			continue
		}
		rec, err := workspaceRecord(wt, expName, varName)
		if err != nil {
			return nil, err
		}
		if !rec.Missing {
			if rec.Dirty, _, err = worktreeStatus(ctx, rec.Path); err != nil {
				return nil, err
			}
		}
		records = append(records, rec)
	}
	return records, nil
}

func workspaceRecord(wt gitWorktree, expName, varName string) (WorktreeRecord, error) {
	rec := WorktreeRecord{
		ExperimentName: expName, VariantName: varName, Path: filepath.Clean(wt.path),
		HeadCommit: wt.head, Locked: wt.locked, LockReason: wt.lockReason,
	}
	path, err := filepath.EvalSymlinks(wt.path)
	switch {
	case err == nil:
		rec.Path = path
	case errors.Is(err, os.ErrNotExist):
		rec.Missing = true
	default:
		return rec, err
	}
	return rec, nil
}

// worktreeStatus reports uncommitted changes or untracked files, and
// gitignored files, in one worktree. Edits that assume-unchanged or
// skip-worktree index flags hide from git status count as uncommitted.
func worktreeStatus(ctx context.Context, root string) (dirty, ignored bool, err error) {
	out, err := runGit(sourceCommand(ctx, root,
		"-c", "core.filemode=true",
		"status", "--porcelain=v2", "--untracked-files=all", "--ignored=matching", "-z"), nil)
	if err != nil {
		return false, false, err
	}
	records := strings.Split(strings.TrimSuffix(string(out), "\x00"), "\x00")
	for i := 0; i < len(records); i++ {
		switch rec := records[i]; {
		case rec == "" || rec[0] == '#':
		case rec[0] == '!':
			ignored = true
		case rec[0] == '2':
			// A rename or copy entry carries its original path in the next record.
			dirty = true
			i++
		default:
			dirty = true
		}
	}
	if !dirty {
		dirty, err = hiddenTrackedEdits(ctx, root)
	}
	return dirty, ignored, err
}

// hiddenTrackedEdits compares the files of flagged index entries with the
// index in a copy of the index whose flags are cleared. The worktree's own
// index stays unchanged.
func hiddenTrackedEdits(ctx context.Context, root string) (bool, error) {
	out, err := runGit(sourceCommand(ctx, root, "ls-files", "-v", "-z"), nil)
	if err != nil {
		return false, err
	}
	var flagged []string
	for entry := range strings.SplitSeq(strings.TrimSuffix(string(out), "\x00"), "\x00") {
		if entry == "" {
			continue
		}
		tag, path, ok := strings.Cut(entry, " ")
		if !ok || len(tag) != 1 {
			return false, fmt.Errorf("invalid git ls-files entry %q", entry)
		}
		// A lowercase tag marks assume-unchanged; S marks skip-worktree.
		if c := tag[0]; c == 'S' || (c >= 'a' && c <= 'z') {
			flagged = append(flagged, path)
		}
	}
	if len(flagged) == 0 {
		return false, nil
	}
	out, err = runGit(sourceCommand(ctx, root, "rev-parse", "--path-format=absolute", "--git-path", "index"), nil)
	if err != nil {
		return false, err
	}
	index, err := os.ReadFile(gitLine(out))
	if err != nil {
		return false, err
	}
	indexDir, err := os.MkdirTemp("", "perilea-close-idx-*")
	if err != nil {
		return false, err
	}
	defer os.RemoveAll(indexDir)
	indexFile := filepath.Join(indexDir, "index")
	if err := os.WriteFile(indexFile, index, 0o600); err != nil {
		return false, err
	}
	indexCommand := func(args ...string) *exec.Cmd {
		// Compare executable bits just as the snapshot index does.
		cmd := sourceCommand(ctx, root, append([]string{"-c", "core.filemode=true"}, args...)...)
		cmd.Env = append(cmd.Env, "GIT_INDEX_FILE="+indexFile)
		return cmd
	}
	list := strings.Join(flagged, "\x00") + "\x00"
	// update-index applies only one of these flag changes per invocation.
	for _, flag := range []string{"--no-assume-unchanged", "--no-skip-worktree"} {
		if _, err := runGit(indexCommand("update-index", flag, "-z", "--stdin"), strings.NewReader(list)); err != nil {
			return false, err
		}
	}
	// Refresh rehashes entries whose stat data changed, so a touched but equal
	// file is not an edit. Exit 1 only reports entries that need an update.
	if _, err := runGit(indexCommand("update-index", "-q", "--refresh"), nil); err != nil && !exitCode(err, 1) {
		return false, err
	}
	_, err = runGit(indexCommand("diff-files", "--quiet", "--"), nil)
	switch {
	case err == nil:
		return false, nil
	case exitCode(err, 1):
		return true, nil
	default:
		return false, err
	}
}

// worktreeAdminDir returns the <common>/worktrees/<id> directory whose gitdir
// file names the worktree at path.
func worktreeAdminDir(commonDir, path string) (string, error) {
	root := filepath.Join(commonDir, "worktrees")
	entries, err := os.ReadDir(root)
	if err != nil {
		return "", err
	}
	want := filepath.Join(filepath.Clean(path), ".git")
	var found []string
	for _, entry := range entries {
		if !entry.IsDir() {
			continue
		}
		admin := filepath.Join(root, entry.Name())
		data, err := os.ReadFile(filepath.Join(admin, "gitdir"))
		if err != nil {
			continue
		}
		gitdir := strings.TrimSuffix(string(data), "\n")
		if !filepath.IsAbs(gitdir) {
			gitdir = filepath.Join(admin, gitdir)
		}
		if filepath.Clean(gitdir) == want {
			found = append(found, admin)
		}
	}
	if len(found) != 1 {
		return "", fmt.Errorf("%w: %d Git worktree entries name %q", domain.ErrConflict, len(found), path)
	}
	return found[0], nil
}

// verifyWorkspaceAdmin confirms, from the worktree's own Git metadata, that
// it still carries the Perilea lock reason, still has the verified HEAD, and
// is still present or still missing.
func verifyWorkspaceAdmin(ctx context.Context, admin, path, reason, head string, missing bool) error {
	locked, err := os.ReadFile(filepath.Join(admin, "locked"))
	if errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("%w: worktree %q is no longer locked", domain.ErrConflict, path)
	}
	if err != nil {
		return err
	}
	if got := strings.TrimSuffix(string(locked), "\n"); got != reason {
		return fmt.Errorf("%w: worktree %q is locked with %q, not %q", domain.ErrConflict, path, got, reason)
	}
	current, err := resolve(gitCommand(ctx, "--git-dir="+admin), "HEAD", "commit")
	if err != nil {
		return fmt.Errorf("%w: read HEAD of worktree %q: %w", domain.ErrConflict, path, err)
	}
	if current != head {
		return fmt.Errorf("%w: HEAD of worktree %q moved from %s to %s", domain.ErrConflict, path, head, current)
	}
	_, err = os.Lstat(path)
	nowMissing := errors.Is(err, os.ErrNotExist)
	if err != nil && !nowMissing {
		return err
	}
	if nowMissing != missing {
		return fmt.Errorf("%w: worktree directory %q appeared or disappeared during close", domain.ErrConflict, path)
	}
	return nil
}

// stagedInIndex reports whether a worktree index, such as the one that Git
// keeps for a missing worktree, differs from commit.
func stagedInIndex(ctx context.Context, mainRoot, index, commit string) (bool, error) {
	if _, err := os.Stat(index); errors.Is(err, os.ErrNotExist) {
		return false, nil
	} else if err != nil {
		return false, err
	}
	cmd := sourceCommand(ctx, mainRoot, "diff-index", "--cached", "--quiet", commit, "--")
	cmd.Env = append(cmd.Env, "GIT_INDEX_FILE="+index)
	_, err := runGit(cmd, nil)
	switch {
	case err == nil:
		return false, nil
	case exitCode(err, 1):
		return true, nil
	default:
		return false, err
	}
}

// OpenWorktree adds a detached worktree that is locked with the Perilea reason
// of the variant. It creates no ref and runs no repository hook. A commit that
// only the code store holds is copied into the source repository first.
func (s *Store) OpenWorktree(ctx context.Context, opts WorktreeOpenOptions) (WorktreeRecord, error) {
	if err := validateWorkspaceName("experiment", opts.ExperimentName); err != nil {
		return WorktreeRecord{}, err
	}
	if err := validateWorkspaceName("variant", opts.VariantName); err != nil {
		return WorktreeRecord{}, err
	}
	if opts.CommitOID != "" && !isObjectID(opts.CommitOID) {
		return WorktreeRecord{}, fmt.Errorf("%w: %q is not a full object ID", domain.ErrInvalidArgument, opts.CommitOID)
	}
	s.workspaceMu.Lock()
	defer s.workspaceMu.Unlock()

	repo, err := loadWorkspaceRepo(ctx, opts.RepoPath)
	if err != nil {
		return WorktreeRecord{}, err
	}
	for _, wt := range repo.worktrees {
		expName, varName, ok := repo.workspace(wt)
		switch {
		case !ok:
		case expName == opts.ExperimentName && varName == opts.VariantName:
			return WorktreeRecord{}, fmt.Errorf("%w: workspace %s/%s already exists at %q",
				domain.ErrConflict, expName, varName, wt.path)
		case expName != opts.ExperimentName && strings.EqualFold(expName, opts.ExperimentName),
			expName == opts.ExperimentName && strings.EqualFold(varName, opts.VariantName):
			return WorktreeRecord{}, fmt.Errorf("%w: workspace %s/%s differs from workspace %s/%s only in letter case",
				domain.ErrConflict, opts.ExperimentName, opts.VariantName, expName, varName)
		}
	}
	var target string
	if opts.Dir == "" {
		target, err = defaultWorkspaceDir(ctx, repo.mainRoot, opts.ExperimentName, opts.VariantName)
	} else {
		target, err = explicitWorkspaceDir(ctx, repo.mainRoot, opts.Dir)
	}
	if err != nil {
		return WorktreeRecord{}, err
	}
	commit, err := s.workspaceCommit(ctx, repo.mainRoot, opts.CommitOID)
	if err != nil {
		return WorktreeRecord{}, err
	}
	reason := WorkspaceLockReason(opts.ExperimentName, opts.VariantName)
	if _, err := runGit(sourceCommand(ctx, repo.mainRoot, "-c", "core.hooksPath="+os.DevNull,
		"worktree", "add", "--detach", "--lock", "--reason", reason, "--", target, commit), nil); err != nil {
		return WorktreeRecord{}, err
	}
	path, err := filepath.EvalSymlinks(target)
	if err != nil {
		return WorktreeRecord{}, err
	}
	return WorktreeRecord{
		ExperimentName: opts.ExperimentName, VariantName: opts.VariantName, Path: path,
		HeadCommit: commit, Locked: true, LockReason: reason,
	}, nil
}

func (s *Store) workspaceCommit(ctx context.Context, mainRoot, commit string) (string, error) {
	if commit == "" {
		return resolve(sourceCommand(ctx, mainRoot), "HEAD", "commit")
	}
	_, err := resolve(sourceCommand(ctx, mainRoot), commit, "commit")
	if errors.Is(err, domain.ErrNotFound) {
		err = s.CopyCommit(ctx, s.barePath, mainRoot, commit)
	}
	return commit, err
}

// defaultWorkspaceDir returns <main-worktree-parent>/.perilea-worktrees/
// <repo-name>/<exp>/<var>. It never chooses another location: every refusal
// names --dir instead. Each existing component must be a real directory inside
// the parent, on the mount of the main worktree, and outside any Git
// repository, so that a symlink cannot move the workspace elsewhere.
func defaultWorkspaceDir(ctx context.Context, mainRoot, expName, varName string) (string, error) {
	refuse := func(kind error, format string, args ...any) error {
		return fmt.Errorf("%w: "+format+"; pass --dir to choose the workspace directory", append([]any{kind}, args...)...)
	}
	parent, repoName := filepath.Dir(mainRoot), filepath.Base(mainRoot)
	if err := validateWorkspaceName("repository", repoName); err != nil {
		return "", fmt.Errorf("%w; pass --dir to choose the workspace directory", err)
	}
	var mainStat syscall.Stat_t
	if err := syscall.Stat(mainRoot, &mainStat); err != nil {
		return "", refuse(domain.ErrPrecondition, "cannot inspect the main worktree %q (%v)", mainRoot, err)
	}
	if err := syscall.Access(parent, accessWriteOK); err != nil {
		return "", refuse(domain.ErrPrecondition, "the parent %q of the main worktree is not writable (%v)", parent, err)
	}

	components := []string{workspaceRootName, repoName, expName, varName}
	dir, nearest := parent, parent
	for i := 0; ; i++ {
		info, err := os.Lstat(dir)
		if errors.Is(err, os.ErrNotExist) {
			break
		}
		if err != nil {
			return "", refuse(domain.ErrPrecondition, "cannot inspect %q (%v)", dir, err)
		}
		if !info.IsDir() {
			return "", refuse(domain.ErrPrecondition, "%q is a symbolic link or not a directory", dir)
		}
		resolved, err := filepath.EvalSymlinks(dir)
		if err != nil {
			return "", refuse(domain.ErrPrecondition, "cannot resolve %q (%v)", dir, err)
		}
		if rel, err := filepath.Rel(parent, resolved); err != nil || !filepath.IsLocal(rel) {
			return "", refuse(domain.ErrPrecondition, "%q resolves to %q outside %q", dir, resolved, parent)
		}
		if st, ok := info.Sys().(*syscall.Stat_t); !ok || uint64(st.Dev) != uint64(mainStat.Dev) {
			return "", refuse(domain.ErrPrecondition, "%q is on a different mount than the main worktree %q", dir, mainRoot)
		}
		inside, err := InsideGitRepository(ctx, dir)
		if err != nil {
			return "", refuse(domain.ErrPrecondition, "cannot tell whether %q is inside a Git repository (%v)", dir, err)
		}
		if inside {
			return "", refuse(domain.ErrPrecondition, "%q is inside a Git repository", dir)
		}
		nearest = dir
		if i == len(components) {
			entries, err := os.ReadDir(dir)
			if err != nil {
				return "", refuse(domain.ErrPrecondition, "cannot read %q (%v)", dir, err)
			}
			if len(entries) > 0 {
				return "", refuse(domain.ErrConflict, "workspace directory %q already exists and is not empty", dir)
			}
			break
		}
		// The workspace root name is fixed; the names below it come from the caller.
		if i > 0 {
			entries, err := os.ReadDir(dir)
			if err != nil {
				return "", refuse(domain.ErrPrecondition, "cannot read %q (%v)", dir, err)
			}
			for _, entry := range entries {
				if name := entry.Name(); name != components[i] && strings.EqualFold(name, components[i]) {
					return "", refuse(domain.ErrConflict, "%q differs from the existing workspace path %q only in letter case",
						components[i], filepath.Join(dir, name))
				}
			}
		}
		dir = filepath.Join(dir, components[i])
	}
	if err := syscall.Access(nearest, accessWriteOK); err != nil {
		return "", refuse(domain.ErrPrecondition, "%q is not writable (%v)", nearest, err)
	}
	return filepath.Join(parent, filepath.Join(components...)), nil
}

// explicitWorkspaceDir accepts an absolute directory that does not exist or is
// empty, outside the main worktree and outside any Git repository. A worktree
// inside another worktree would look like a nested repository to snapshots.
func explicitWorkspaceDir(ctx context.Context, mainRoot, dir string) (string, error) {
	if strings.ContainsFunc(dir, unicode.IsControl) {
		return "", fmt.Errorf("%w: workspace directory %q contains a control character", domain.ErrInvalidArgument, dir)
	}
	if !filepath.IsAbs(dir) {
		return "", fmt.Errorf("%w: workspace directory %q must be an absolute path", domain.ErrInvalidArgument, dir)
	}
	existing := filepath.Clean(dir)
	var missing []string
	for {
		_, err := os.Lstat(existing)
		if err == nil {
			break
		}
		if !errors.Is(err, os.ErrNotExist) {
			return "", err
		}
		missing = append([]string{filepath.Base(existing)}, missing...)
		existing = filepath.Dir(existing)
	}
	canonical, err := filepath.EvalSymlinks(existing)
	if err != nil {
		return "", err
	}
	target := filepath.Join(append([]string{canonical}, missing...)...)
	if strings.ContainsFunc(target, unicode.IsControl) {
		return "", fmt.Errorf("%w: resolved workspace directory %q contains a control character", domain.ErrInvalidArgument, target)
	}
	if len(missing) == 0 {
		entries, err := os.ReadDir(target)
		if err != nil {
			return "", fmt.Errorf("%w: workspace directory %q: %w", domain.ErrInvalidArgument, dir, err)
		}
		if len(entries) > 0 {
			return "", fmt.Errorf("%w: workspace directory %q already exists and is not empty", domain.ErrInvalidArgument, dir)
		}
	}
	// A sibling that differs only in case is the same directory on a
	// case-insensitive file system.
	if len(missing) <= 1 {
		entries, err := os.ReadDir(filepath.Dir(target))
		if err != nil {
			return "", fmt.Errorf("%w: workspace directory %q: %w", domain.ErrInvalidArgument, dir, err)
		}
		base := filepath.Base(target)
		for _, entry := range entries {
			if name := entry.Name(); name != base && strings.EqualFold(name, base) {
				return "", fmt.Errorf("%w: workspace directory %q differs from the existing %q only in letter case",
					domain.ErrConflict, dir, filepath.Join(filepath.Dir(target), name))
			}
		}
	}
	if target == mainRoot || strings.HasPrefix(target, mainRoot+string(filepath.Separator)) {
		return "", fmt.Errorf("%w: workspace directory %q is inside the main worktree %q", domain.ErrInvalidArgument, dir, mainRoot)
	}
	inside, err := InsideGitRepository(ctx, canonical)
	if err != nil {
		return "", fmt.Errorf("%w: cannot tell whether workspace directory %q is inside a Git repository: %w",
			domain.ErrPrecondition, dir, err)
	}
	if inside {
		return "", fmt.Errorf("%w: workspace directory %q is inside a Git worktree or repository", domain.ErrInvalidArgument, dir)
	}
	return target, nil
}

// InsideGitRepository fails closed: only Git's own "not a git repository"
// answer means outside. A corrupt or unreadable repository marker is an error.
func InsideGitRepository(ctx context.Context, dir string) (bool, error) {
	cmd := sourceCommand(ctx, dir, "rev-parse", "--git-dir")
	cmd.Env = append(cmd.Env, "LC_ALL=C") // The answer below is Git's untranslated message.
	_, err := runGit(cmd, nil)
	if err == nil {
		return true, nil
	}
	if exitCode(err, 128) && strings.Contains(strings.ToLower(err.Error()), "not a git repository") {
		// Also walk ancestors for any .git entry so unreadable .git directories
		// or dangling gitdir files fail closed even when rev-parse reports "not a git repository".
		for cur := filepath.Clean(dir); ; {
			_, lerr := os.Lstat(filepath.Join(cur, ".git"))
			if lerr == nil {
				return true, nil
			}
			if !errors.Is(lerr, os.ErrNotExist) {
				return false, lerr
			}
			parent := filepath.Dir(cur)
			if parent == cur {
				break
			}
			cur = parent
		}
		return false, nil
	}
	return false, err
}

// CloseWorktree removes one Perilea workspace and its Git worktree metadata. A
// refused close changes nothing. DiscardDirty accepts only the loss of
// uncommitted changes and DiscardIgnored only the loss of gitignored files. No
// option accepts a HEAD commit that no ref holds, a snapshot in progress, or a
// CheckSafe refusal. Close never prunes other worktrees.
func (s *Store) CloseWorktree(ctx context.Context, opts WorktreeCloseOptions) (WorktreeRecord, error) {
	if err := validateWorkspaceName("experiment", opts.ExperimentName); err != nil {
		return WorktreeRecord{}, err
	}
	if err := validateWorkspaceName("variant", opts.VariantName); err != nil {
		return WorktreeRecord{}, err
	}
	s.workspaceMu.Lock()
	defer s.workspaceMu.Unlock()

	repo, err := loadWorkspaceRepo(ctx, opts.RepoPath)
	if err != nil {
		return WorktreeRecord{}, err
	}
	reason := WorkspaceLockReason(opts.ExperimentName, opts.VariantName)
	var matches []gitWorktree
	for _, wt := range repo.worktrees {
		if wt.locked && wt.lockReason == reason {
			matches = append(matches, wt)
		}
	}
	switch len(matches) {
	case 0:
		defaultPath := canonicalWorktreePath(filepath.Join(filepath.Dir(repo.mainRoot), workspaceRootName,
			filepath.Base(repo.mainRoot), opts.ExperimentName, opts.VariantName))
		for _, wt := range repo.worktrees[1:] {
			if canonicalWorktreePath(wt.path) == defaultPath {
				return WorktreeRecord{}, fmt.Errorf("%w: worktree %q is not locked as Perilea workspace %s/%s",
					domain.ErrPrecondition, wt.path, opts.ExperimentName, opts.VariantName)
			}
		}
		return WorktreeRecord{}, fmt.Errorf("%w: workspace %s/%s", domain.ErrNotFound, opts.ExperimentName, opts.VariantName)
	case 1:
	default:
		return WorktreeRecord{}, fmt.Errorf("%w: %d worktrees carry the lock reason %q", domain.ErrConflict, len(matches), reason)
	}
	wt := matches[0]
	rec, err := workspaceRecord(wt, opts.ExperimentName, opts.VariantName)
	if err != nil {
		return rec, err
	}
	admin, err := worktreeAdminDir(repo.commonDir, wt.path)
	if err != nil {
		return rec, err
	}
	if err := verifyWorkspaceAdmin(ctx, admin, wt.path, reason, rec.HeadCommit, rec.Missing); err != nil {
		return rec, err
	}

	release, err := s.beginClose(rec.Path)
	if err != nil {
		return rec, err
	}
	defer release()
	if opts.CheckSafe != nil {
		if err := opts.CheckSafe(rec.Path); err != nil {
			return rec, fmt.Errorf("workspace %s/%s is in use: %w", opts.ExperimentName, opts.VariantName, err)
		}
	}
	var ignored bool
	if rec.Missing {
		// Git keeps the staged index of a missing worktree in its metadata.
		rec.Dirty, err = stagedInIndex(ctx, repo.mainRoot, filepath.Join(admin, "index"), rec.HeadCommit)
	} else {
		rec.Dirty, ignored, err = worktreeStatus(ctx, rec.Path)
	}
	if err != nil {
		return rec, err
	}
	if rec.Dirty && !opts.DiscardDirty {
		return rec, fmt.Errorf("%w: workspace %q has uncommitted changes or untracked files; pass --discard-dirty to lose them",
			domain.ErrDirtyWorktree, rec.Path)
	}
	ignoredError := func() error {
		return fmt.Errorf("%w: workspace %q has gitignored files; pass --discard-ignored to lose them",
			domain.ErrPrecondition, rec.Path)
	}
	if ignored && !opts.DiscardIgnored {
		return rec, ignoredError()
	}
	// A missing worktree's metadata is the only record of its HEAD commit.
	pinned, err := s.commitPinned(ctx, repo.mainRoot, rec.HeadCommit)
	if err != nil {
		return rec, err
	}
	if !pinned {
		return rec, fmt.Errorf("%w: HEAD commit %s of workspace %q is held by no branch, tag, remote ref, or variant snapshot ref; snapshot it as a variant revision first",
			domain.ErrPrecondition, rec.HeadCommit, rec.Path)
	}

	// CheckSafe and the checks above take time, so the worktree that is about
	// to be removed must still be the one that they verified.
	if err := verifyWorkspaceAdmin(ctx, admin, wt.path, reason, rec.HeadCommit, rec.Missing); err != nil {
		return rec, err
	}
	// A cancel between unlock and remove or re-lock would leave an unlocked
	// worktree that is no longer a workspace, or a half-deleted directory.
	ctx = context.WithoutCancel(ctx)
	if _, err := runGit(sourceCommand(ctx, repo.mainRoot, "worktree", "unlock", "--", wt.path), nil); err != nil {
		return rec, err
	}
	args := []string{"worktree", "remove"}
	if rec.Dirty {
		args = append(args, "--force")
	}
	if s.beforeWorktreeRemoval != nil {
		s.beforeWorktreeRemoval()
	}
	// Git removes ignored files even without --force. Check again after
	// unlocking and restore the lock on refusal just as on a failed remove.
	if !rec.Missing && !opts.DiscardIgnored {
		var paths []byte
		paths, err = runGit(sourceCommand(ctx, rec.Path, "ls-files", "--others", "--ignored", "--exclude-standard", "--directory", "-z"), nil)
		if err == nil && len(paths) != 0 {
			err = ignoredError()
		}
	}
	if err == nil {
		_, err = runGit(sourceCommand(ctx, repo.mainRoot, append(args, "--", wt.path)...), nil)
	}
	if err != nil {
		if _, lockErr := runGit(sourceCommand(ctx, repo.mainRoot, "worktree", "lock", "--reason", reason, "--", wt.path), nil); lockErr != nil {
			return rec, errors.Join(err, fmt.Errorf("restore workspace lock: %w", lockErr))
		}
		return rec, err
	}
	return rec, nil
}

func canonicalWorktreePath(path string) string {
	if resolved, err := filepath.EvalSymlinks(path); err == nil {
		return resolved
	}
	return filepath.Clean(path)
}

// commitPinned reports whether a branch, tag, or remote ref of the source
// repository, or a permanent refs/perilea/ ref of the code store, holds
// commit. Smoke and staging refs are temporary and do not count. An unknown
// commit is not pinned.
func (s *Store) commitPinned(ctx context.Context, mainRoot, commit string) (bool, error) {
	if !isObjectID(commit) {
		return false, nil
	}
	out, err := runGit(sourceCommand(ctx, mainRoot, "rev-list", "-n", "1", commit, "--not", "--branches", "--tags", "--remotes"), nil)
	if err != nil {
		return false, err
	}
	if len(strings.TrimSpace(string(out))) == 0 {
		return true, nil
	}
	if _, err := resolve(s.command(ctx), commit, "commit"); errors.Is(err, domain.ErrNotFound) {
		return false, nil
	} else if err != nil {
		return false, err
	}
	out, err = runGit(s.command(ctx, "for-each-ref", "--format=%(refname)", "--contains", commit, "refs/perilea/"), nil)
	if err != nil {
		return false, err
	}
	for ref := range strings.SplitSeq(strings.TrimSpace(string(out)), "\n") {
		if ref != "" && !strings.HasPrefix(ref, "refs/perilea/smoke/") && !strings.HasPrefix(ref, "refs/perilea/staging/") {
			return true, nil
		}
	}
	return false, nil
}

type worktreeUse struct {
	snapshots int
	closing   bool
}

// beginSnapshot registers a snapshot of a worktree root. It fails while a close
// of that worktree runs.
func (s *Store) beginSnapshot(root string) (func(), error) {
	s.worktreeUsesMu.Lock()
	defer s.worktreeUsesMu.Unlock()
	if s.worktreeUses == nil {
		s.worktreeUses = make(map[string]*worktreeUse)
	}
	use := s.worktreeUses[root]
	if use == nil {
		use = &worktreeUse{}
		s.worktreeUses[root] = use
	}
	if use.closing {
		return nil, fmt.Errorf("%w: workspace %q is closing", domain.ErrConflict, root)
	}
	use.snapshots++
	return func() {
		s.worktreeUsesMu.Lock()
		defer s.worktreeUsesMu.Unlock()
		if use.snapshots--; use.snapshots == 0 && !use.closing {
			delete(s.worktreeUses, root)
		}
	}, nil
}

// beginClose excludes snapshots of a worktree root until release. It fails
// while a snapshot or another close of that worktree runs.
func (s *Store) beginClose(root string) (func(), error) {
	s.worktreeUsesMu.Lock()
	defer s.worktreeUsesMu.Unlock()
	if s.worktreeUses == nil {
		s.worktreeUses = make(map[string]*worktreeUse)
	}
	if use := s.worktreeUses[root]; use != nil {
		return nil, fmt.Errorf("%w: a snapshot of workspace %q is in progress", domain.ErrConflict, root)
	}
	s.worktreeUses[root] = &worktreeUse{closing: true}
	return func() {
		s.worktreeUsesMu.Lock()
		defer s.worktreeUsesMu.Unlock()
		delete(s.worktreeUses, root)
	}, nil
}
