package gitstore

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"

	"golang.org/x/sys/unix"

	"github.com/ennes323/perilea/internal/domain"
)

func (s *Store) SnapshotWorktree(ctx context.Context, opts domain.SnapshotOptions) (domain.SnapshotResult, error) {
	var result domain.SnapshotResult
	if opts.RepoPath == "" {
		return result, fmt.Errorf("%w: source repository path is required", domain.ErrInvalidArgument)
	}
	ref := opts.GitRef
	if ref == "" && opts.VariantID != "" && opts.Revision > 0 {
		ref = domain.VariantGitRef(opts.VariantID, opts.Revision)
	}
	if err := validateGitRef(ref); err != nil {
		return result, err
	}

	worktree, err := ResolveWorktree(ctx, opts.RepoPath)
	if err != nil {
		return result, err
	}
	repo, gitCommonDir := worktree.WorktreeRoot, worktree.GitCommonDir
	release, err := s.beginSnapshot(repo)
	if err != nil {
		return result, err
	}
	defer release()
	rechecked, err := ResolveWorktree(ctx, repo)
	if err != nil {
		return result, err
	}
	if rechecked.WorktreeRoot != repo {
		return result, fmt.Errorf("%w: worktree %q changed root during snapshot", domain.ErrInvalidArgument, opts.RepoPath)
	}
	if err := checkCommonDir(rechecked, opts.ExpectedCommonDir); err != nil {
		return result, err
	}
	gitCommonDir = rechecked.GitCommonDir
	if s.onSnapshotLocked != nil {
		s.onSnapshotLocked(repo)
	}

	var (
		elig         deltaEligibility
		eligErr      error
		optStatusOut []byte
		optStatusErr error
		nestedErr    error
		precheckWG   sync.WaitGroup
	)
	precheckWG.Add(2)
	go func() {
		defer precheckWG.Done()
		optStatusOut, optStatusErr = snapshotStatus(ctx, repo, true)
	}()
	go func() {
		defer precheckWG.Done()
		nestedErr = checkNestedRepos(ctx, repo)
	}()
	elig, eligErr = inspectDeltaEligibility(ctx, repo, gitCommonDir)
	precheckWG.Wait()
	if eligErr != nil {
		return result, eligErr
	}

	// A configured filter is harmless only for the exact clean index we
	// checked. Changed paths may have additional attributes or filters.
	if elig.canUseDelta && elig.filterIndex != nil {
		status, err := parsePorcelainV2Status(optStatusOut)
		elig.canUseDelta = optStatusErr == nil && err == nil && !status.dirty && status.sourceCommit != "" && !status.forceFallback
	}
	canUseDelta := elig.canUseDelta
	var statusOut []byte
	if canUseDelta {
		if optStatusErr != nil {
			return result, optStatusErr
		}
		statusOut = optStatusOut
	} else {
		// Match the temporary index even if the source ignores mode changes.
		statusOut, err = snapshotStatus(ctx, repo, false)
		if err != nil {
			return result, err
		}
	}
	parsedStatus, err := parsePorcelainV2Status(statusOut)
	if err != nil {
		return result, err
	}
	if !parsedStatus.dirty && !canUseDelta {
		hiddenDirty, err := hiddenTrackedEdits(ctx, repo)
		if err != nil {
			return result, err
		}
		if hiddenDirty {
			parsedStatus.dirty = true
		}
	}
	if opts.CleanOnly && parsedStatus.dirty {
		return result, domain.ErrDirtyWorktree
	}
	if parsedStatus.sourceCommit == "" || parsedStatus.forceFallback {
		canUseDelta = false
	}

	var (
		sourceCommit = parsedStatus.sourceCommit
		sourceBranch = parsedStatus.sourceBranch
		sourceTree   string
		tree         string
	)

	if canUseDelta {
		if nestedErr != nil {
			return result, nestedErr
		}
		var versions map[string]snapshotFileVersion
		if elig.filterIndex != nil {
			versions = make(map[string]snapshotFileVersion, len(elig.tracked))
			for path := range elig.tracked {
				if err := ctx.Err(); err != nil {
					return result, err
				}
				version, err := snapshotVersion(repo, path)
				if err != nil {
					return result, err
				}
				versions[path] = version
			}
		}
		tree, sourceTree, err = s.snapshotWorktreeDelta(ctx, repo, opts, sourceCommit, elig, parsedStatus)
		if err != nil {
			return result, err
		}
		if versions != nil {
			if err := verifyFilterSnapshot(ctx, repo, gitCommonDir, versions, elig.filterIndex, statusOut); err != nil {
				return result, err
			}
		}
	} else {
		tree, sourceTree, err = s.snapshotWorktreeFull(ctx, repo, opts, sourceCommit, elig.tracked, nestedErr)
		if err != nil {
			return result, err
		}
		// Recheck the source identity and visible changes as well as the
		// individual files. A clean filtered checkout can differ from HEAD.
		current, err := snapshotStatus(ctx, repo, elig.canUseDelta)
		if err != nil {
			return result, err
		}
		if !bytes.Equal(statusOut, current) {
			return result, &domain.SnapshotGuardError{Detail: "source status changed during snapshot; retry"}
		}
		if !parsedStatus.dirty && !elig.canUseDelta {
			hidden, err := hiddenTrackedEdits(ctx, repo)
			if err != nil {
				return result, err
			}
			if hidden {
				return result, &domain.SnapshotGuardError{Detail: "hidden tracked files changed during snapshot; retry"}
			}
		}
	}

	args := []string{"commit-tree", tree}
	if sourceCommit != "" {
		args = append(args, "-p", sourceCommit)
	}
	cmd := s.command(ctx, args...)
	cmd.Env = append(cmd.Env, "GIT_AUTHOR_NAME=Perilea", "GIT_AUTHOR_EMAIL=perilea@localhost",
		"GIT_COMMITTER_NAME=Perilea", "GIT_COMMITTER_EMAIL=perilea@localhost")
	message := opts.CommitMessage
	if message == "" {
		message = "Perilea worktree snapshot"
	}

	var (
		commit    string
		stat      string
		commitErr error
		statErr   error
		finalWG   sync.WaitGroup
	)
	if sourceCommit != "" && tree != sourceTree {
		finalWG.Add(1)
		go func() {
			defer finalWG.Done()
			stat, statErr = s.diffStat(ctx, sourceTree, tree)
		}()
	}
	out, commitErr := runGit(cmd, strings.NewReader(message+"\n"))
	finalWG.Wait()
	if commitErr != nil {
		return result, commitErr
	}
	if statErr != nil {
		return result, statErr
	}
	commit = gitLine(out)
	if err := s.pin(ctx, ref, commit); err != nil {
		return result, err
	}
	return domain.SnapshotResult{
		SnapshotCommit: commit,
		CodeTreeHash:   tree,
		GitRef:         ref,
		SourceWorktree: repo,
		SourceBranch:   sourceBranch,
		SourceCommit:   sourceCommit,
		Dirty:          parsedStatus.dirty,
		DiffStat:       stat,
	}, nil
}

func snapshotStatus(ctx context.Context, repo string, optimized bool) ([]byte, error) {
	if !optimized {
		return runGit(sourceCommand(ctx, repo,
			"-c", "core.filemode=true", "status", "--porcelain=v2", "--branch", "--no-renames", "--untracked-files=all", "-z",
		), nil)
	}
	cmd := sourceCommand(ctx, repo,
		"-c", "core.filemode=true",
		"-c", "core.symlinks=true",
		"-c", "core.autocrlf=false",
		"-c", "core.trustctime=true",
		"-c", "core.checkStat=default",
		"-c", "core.attributesFile="+os.DevNull,
		"status", "--porcelain=v2", "--branch", "--no-renames", "--untracked-files=all", "-z",
	)
	cmd.Env = append(cmd.Env, "GIT_ATTR_NOSYSTEM=1")
	return runGit(cmd, nil)
}

type deltaEligibility struct {
	filterIndex     []byte // set only when configured filters require a clean, stable index
	canUseDelta     bool
	tracked         map[string]struct{}
	trackedSymlinks []string
}

func inspectDeltaEligibility(ctx context.Context, repo, gitCommonDir string) (deltaEligibility, error) {
	var elig deltaEligibility
	hasExternalAttrs := hasExternalGitAttributes(gitCommonDir)

	var (
		configSafe, filters bool
		configErr           error
		lsOut               []byte
		lsErr               error
		wg                  sync.WaitGroup
	)
	if !hasExternalAttrs {
		wg.Add(1)
		go func() {
			defer wg.Done()
			configSafe, filters, configErr = deltaConfig(ctx, repo)
		}()
	}
	lsOut, lsErr = runGit(sourceCommand(ctx, repo, "ls-files", "-v", "--stage", "-z"), nil)
	wg.Wait()
	if lsErr != nil {
		return elig, lsErr
	}
	if configErr != nil {
		return elig, configErr
	}

	tracked := make(map[string]struct{})
	var trackedSymlinks []string
	indexSafe := true

	for entry := range strings.SplitSeq(strings.TrimSuffix(string(lsOut), "\x00"), "\x00") {
		if entry == "" {
			continue
		}
		header, path, ok := strings.Cut(entry, "\t")
		if !ok {
			return elig, fmt.Errorf("invalid git ls-files entry %q", entry)
		}
		fields := strings.Fields(header)
		if len(fields) < 4 {
			return elig, fmt.Errorf("invalid git ls-files header %q", header)
		}
		tag, mode, stage := fields[0], fields[1], fields[3]
		if mode == "160000" {
			return elig, submoduleGuard(path)
		}
		if tag != "H" || stage != "0" {
			indexSafe = false
		}
		if isGitAttributesPath(path) {
			indexSafe = false
		}
		if mode == "120000" {
			trackedSymlinks = append(trackedSymlinks, path)
		}
		tracked[path] = struct{}{}
	}

	elig.tracked = tracked
	elig.trackedSymlinks = trackedSymlinks
	elig.canUseDelta = !hasExternalAttrs && configSafe && indexSafe
	if elig.canUseDelta && filters {
		elig.filterIndex = lsOut
		elig.canUseDelta = len(tracked) > 0 && filtersUnused(ctx, repo, tracked)
	}
	return elig, nil
}

func isGitAttributesPath(path string) bool {
	return path == ".gitattributes" || strings.HasSuffix(path, "/.gitattributes")
}

func hasExternalGitAttributes(gitCommonDir string) bool {
	if gitCommonDir != "" && fileHasActiveAttributes(filepath.Join(gitCommonDir, "info", "attributes")) {
		return true
	}
	if xdg := os.Getenv("XDG_CONFIG_HOME"); xdg != "" {
		if fileHasActiveAttributes(filepath.Join(xdg, "git", "attributes")) {
			return true
		}
	} else if home, err := os.UserHomeDir(); err == nil && home != "" {
		if fileHasActiveAttributes(filepath.Join(home, ".config", "git", "attributes")) {
			return true
		}
	}
	if fileHasActiveAttributes("/etc/gitattributes") {
		return true
	}
	return false
}

func fileHasActiveAttributes(path string) bool {
	data, err := os.ReadFile(path)
	if err != nil {
		return !errors.Is(err, os.ErrNotExist)
	}
	for line := range bytes.SplitSeq(data, []byte("\n")) {
		trimmed := bytes.TrimSpace(line)
		if len(trimmed) > 0 && trimmed[0] != '#' {
			return true
		}
	}
	return false
}

// Config values (including filter commands) can contain newlines. Only
// NUL records preserve the boundary between a command and the next key.
func deltaConfig(ctx context.Context, repo string) (safe, filters bool, err error) {
	out, err := sourceCommand(ctx, repo, "config", "-z", "--get-regexp",
		"^(core\\.(autocrlf|eol|filemode|symlinks|attributesfile|trustctime|checkstat|ignorestat)|filter\\.)").CombinedOutput()
	if err != nil {
		if exitCode(err, 1) {
			return len(out) == 0, false, nil
		}
		return false, false, err
	}
	for len(out) > 0 {
		record, rest, ok := bytes.Cut(out, []byte{0})
		if !ok {
			return false, false, nil
		}
		out = rest
		key, value, ok := strings.Cut(string(record), "\n")
		if !ok {
			return false, false, nil
		}
		if strings.HasPrefix(key, "filter.") {
			filters = true
			continue
		}
		switch key {
		case "core.autocrlf", "core.ignorestat":
			safe = strings.EqualFold(value, "false") || value == "0"
		case "core.eol":
			safe = value == ""
		case "core.filemode", "core.symlinks", "core.trustctime":
			safe = strings.EqualFold(value, "true") || value == "1"
		case "core.attributesfile":
			safe = value == os.DevNull
		case "core.checkstat":
			safe = strings.EqualFold(value, "default")
		default:
			return false, false, nil
		}
		if !safe {
			return false, false, nil
		}
	}
	return true, filters, nil
}

// Ignored .gitattributes files can still affect tracked paths. Reject
// their presence even if a rule reports the literal value "unspecified".
func filtersUnused(ctx context.Context, repo string, tracked map[string]struct{}) bool {
	dirs := make(map[string]bool)
	var input, expected bytes.Buffer
	for path := range tracked {
		for dir := filepath.Dir(path); !dirs[dir]; dir = filepath.Dir(dir) {
			dirs[dir] = true
			if _, err := os.Lstat(filepath.Join(repo, dir, ".gitattributes")); !errors.Is(err, os.ErrNotExist) {
				return false
			}
		}
		input.WriteString(path + "\x00")
		expected.WriteString(path + "\x00filter\x00unspecified\x00")
	}
	cmd := sourceCommand(ctx, repo, "check-attr", "--stdin", "-z", "filter")
	cmd.Stdin = &input
	out, err := cmd.CombinedOutput()
	return err == nil && bytes.Equal(out, expected.Bytes())
}

// Keep the full path's file identity and status checks, including index
// flags that can make status blind to edits.
func verifyFilterSnapshot(ctx context.Context, repo, common string, versions map[string]snapshotFileVersion, index, status []byte) error {
	for path, before := range versions {
		if err := ctx.Err(); err != nil {
			return err
		}
		after, err := snapshotVersion(repo, path)
		if err != nil {
			return err
		}
		if before != after {
			return &domain.SnapshotGuardError{Path: path, Detail: "file changed during snapshot; retry"}
		}
	}
	current, err := snapshotStatus(ctx, repo, true)
	if err != nil {
		return err
	}
	rechecked, err := inspectDeltaEligibility(ctx, repo, common)
	if err != nil {
		return err
	}
	if !bytes.Equal(current, status) || !rechecked.canUseDelta || !bytes.Equal(rechecked.filterIndex, index) {
		return &domain.SnapshotGuardError{Detail: "source changed during snapshot; retry"}
	}
	return nil
}

type porcelainV2Status struct {
	sourceCommit  string
	sourceBranch  string
	dirty         bool
	forceFallback bool
	changed       map[string]struct{}
	indexDeleted  map[string]struct{}
	untracked     map[string]struct{}
}

func parsePorcelainV2Status(out []byte) (porcelainV2Status, error) {
	var (
		res       porcelainV2Status
		rawBranch string
	)
	if len(out) == 0 {
		return res, nil
	}
	records := strings.Split(strings.TrimSuffix(string(out), "\x00"), "\x00")
	for i := 0; i < len(records); i++ {
		rec := records[i]
		if rec == "" {
			continue
		}
		if strings.HasPrefix(rec, "# ") {
			if oid, ok := strings.CutPrefix(rec, "# branch.oid "); ok {
				if oid != "(initial)" {
					res.sourceCommit = oid
				}
			} else if head, ok := strings.CutPrefix(rec, "# branch.head "); ok {
				if head != "(detached)" {
					rawBranch = head
				}
			}
			continue
		}
		res.dirty = true
		switch rec[0] {
		case '1':
			xy, sub, path, ok := parsePorcelainV2Ordinary(rec)
			if !ok {
				return res, fmt.Errorf("invalid git status entry %q", rec)
			}
			if sub != "N..." {
				res.forceFallback = true
				continue
			}
			if isGitAttributesPath(path) {
				res.forceFallback = true
				continue
			}
			if xy[0] == 'D' {
				if res.indexDeleted == nil {
					res.indexDeleted = make(map[string]struct{})
				}
				res.indexDeleted[path] = struct{}{}
			} else {
				if res.changed == nil {
					res.changed = make(map[string]struct{})
				}
				res.changed[path] = struct{}{}
			}
		case '2':
			// With --no-renames, rename/copy entries should not appear; consume
			// the extra NUL-terminated origPath and fall back safely if one does.
			i++
			res.forceFallback = true
		case 'u':
			res.forceFallback = true
		case '?':
			if !strings.HasPrefix(rec, "? ") {
				return res, fmt.Errorf("invalid git status untracked entry %q", rec)
			}
			path := rec[2:]
			if strings.HasSuffix(path, "/") {
				return res, submoduleGuard(strings.TrimSuffix(path, "/"))
			}
			if isGitAttributesPath(path) {
				res.forceFallback = true
				continue
			}
			if res.untracked == nil {
				res.untracked = make(map[string]struct{})
			}
			res.untracked[path] = struct{}{}
		}
	}
	if res.sourceCommit != "" {
		res.sourceBranch = rawBranch
	}
	return res, nil
}

// parsePorcelainV2Ordinary extracts XY, submodule state, and literal path from:
// 1 <XY> <sub> <mH> <mI> <mW> <hH> <hI> <path>
func parsePorcelainV2Ordinary(rec string) (xy, sub, path string, ok bool) {
	rest := rec
	var fields [8]string
	for i := range 8 {
		sp := strings.IndexByte(rest, ' ')
		if sp < 0 {
			return "", "", "", false
		}
		fields[i] = rest[:sp]
		rest = rest[sp+1:]
	}
	if len(fields[1]) != 2 || rest == "" {
		return "", "", "", false
	}
	return fields[1], fields[2], rest, true
}

func (s *Store) snapshotWorktreeDelta(
	ctx context.Context,
	repo string,
	opts domain.SnapshotOptions,
	sourceCommit string,
	elig deltaEligibility,
	status porcelainV2Status,
) (tree, sourceTree string, err error) {
	// Merge changed and untracked paths; untracked takes precedence for size limits
	// (e.g. git rm --cached on a non-ignored file still present in the worktree).
	checkSet := make(map[string]bool, len(status.changed)+len(status.untracked))
	for path := range status.changed {
		checkSet[path] = false
	}
	for path := range status.untracked {
		checkSet[path] = true
	}

	var deltaDelete []string
	deletedSet := make(map[string]struct{}, len(status.indexDeleted))
	for path := range status.indexDeleted {
		if _, isUntracked := status.untracked[path]; !isUntracked {
			deltaDelete = append(deltaDelete, path)
			deletedSet[path] = struct{}{}
		}
	}

	toCheck := make([]string, 0, len(checkSet))
	for path := range checkSet {
		toCheck = append(toCheck, path)
	}
	slices.Sort(toCheck)

	guard := newWorktreeGuardState(repo, opts)
	deltaAdd := make([]string, 0, len(toCheck))
	for _, path := range toCheck {
		untracked := checkSet[path]
		ok, err := guard.checkPath(ctx, path, untracked)
		if err != nil {
			return "", "", err
		}
		if ok {
			deltaAdd = append(deltaAdd, path)
		} else if !untracked {
			if _, already := deletedSet[path]; !already {
				deltaDelete = append(deltaDelete, path)
				deletedSet[path] = struct{}{}
			}
		}
	}

	// Re-validate untouched tracked symlinks against the live worktree in case
	// a new/ignored symlink created an escaping chain.
	for _, sym := range elig.trackedSymlinks {
		if _, checked := checkSet[sym]; checked {
			continue
		}
		if _, deleted := deletedSet[sym]; deleted {
			continue
		}
		if _, err := guard.checkPath(ctx, sym, false); err != nil {
			return "", "", err
		}
	}

	sourceTree, fetched, err := s.ensureCommitTree(ctx, repo, sourceCommit, sourceCommit)
	if err != nil {
		return "", "", err
	}

	buildDeltaTree := func() (string, error) {
		if len(deltaAdd) == 0 && len(deltaDelete) == 0 {
			return sourceTree, s.checkTreeGuards(ctx, sourceTree)
		}
		indexDir, err := os.MkdirTemp("", "perilea-idx-*")
		if err != nil {
			return "", err
		}
		defer os.RemoveAll(indexDir)
		indexCommand := s.makeIndexCommand(ctx, repo, indexDir)

		if _, err := runGit(indexCommand("read-tree", sourceCommit), nil); err != nil {
			return "", err
		}
		if len(deltaDelete) > 0 {
			slices.Sort(deltaDelete)
			list := strings.NewReader(strings.Join(deltaDelete, "\x00") + "\x00")
			if _, err := runGit(indexCommand("update-index", "--force-remove", "-z", "--stdin"), list); err != nil {
				return "", err
			}
		}
		if len(deltaAdd) > 0 {
			list := strings.NewReader(strings.Join(deltaAdd, "\x00") + "\x00")
			if _, err := runGit(indexCommand("add", "-f", "--pathspec-from-file=-", "--pathspec-file-nul"), list); err != nil {
				return "", err
			}
		}
		out, err := runGit(indexCommand("write-tree"), nil)
		if err != nil {
			return "", err
		}
		built := gitLine(out)
		return built, s.checkBuiltTree(ctx, built, opts, elig.tracked, deltaAdd)
	}
	tree, err = buildDeltaTree()
	var guardErr *domain.SnapshotGuardError
	if err != nil && !fetched && !errors.As(err, &guardErr) {
		if fetchErr := s.fetch(ctx, repo, sourceCommit); fetchErr == nil {
			tree, err = buildDeltaTree()
		}
	}
	if err != nil {
		return "", "", err
	}
	return tree, sourceTree, nil
}

// The full path reads every selected file through git add, including files
// invisible to git status. Check inode identity and timestamps around that read.
type snapshotFileVersion struct {
	dev, ino     uint64
	size         int64
	mode         uint32
	mtime, ctime unix.Timespec
}

func snapshotVersion(repo, path string) (snapshotFileVersion, error) {
	var st unix.Stat_t
	if err := unix.Lstat(filepath.Join(repo, filepath.FromSlash(path)), &st); err != nil {
		return snapshotFileVersion{}, err
	}
	return snapshotFileVersion{uint64(st.Dev), uint64(st.Ino), st.Size, uint32(st.Mode), st.Mtim, st.Ctim}, nil
}

func (s *Store) snapshotWorktreeFull(
	ctx context.Context,
	repo string,
	opts domain.SnapshotOptions,
	sourceCommit string,
	tracked map[string]struct{},
	nestedErr error,
) (tree, sourceTree string, err error) {
	paths, err := snapshotPathsWithTrackedAndNested(ctx, repo, opts, tracked, nestedErr)
	if err != nil {
		return "", "", err
	}
	if sourceCommit != "" {
		sourceTree, _, err = s.ensureCommitTree(ctx, repo, sourceCommit, sourceCommit)
		if err != nil {
			return "", "", err
		}
	}
	indexDir, err := os.MkdirTemp("", "perilea-idx-*")
	if err != nil {
		return "", "", err
	}
	defer os.RemoveAll(indexDir)
	indexCommand := s.makeIndexCommand(ctx, repo, indexDir)
	before := make([]snapshotFileVersion, len(paths))
	for i, path := range paths {
		if err := ctx.Err(); err != nil {
			return "", "", err
		}
		before[i], err = snapshotVersion(repo, path)
		if err != nil {
			return "", "", err
		}
	}
	if len(paths) != 0 {
		list := strings.NewReader(strings.Join(paths, "\x00") + "\x00")
		if _, err := runGit(indexCommand("add", "-f", "--pathspec-from-file=-", "--pathspec-file-nul"), list); err != nil {
			return "", "", err
		}
	}
	out, err := runGit(indexCommand("write-tree"), nil)
	if err != nil {
		return "", "", err
	}
	tree = gitLine(out)
	if err := s.checkBuiltTree(ctx, tree, opts, tracked, paths); err != nil {
		return "", "", err
	}
	for i, path := range paths {
		if err := ctx.Err(); err != nil {
			return "", "", err
		}
		after, err := snapshotVersion(repo, path)
		if err != nil {
			return "", "", err
		}
		if after != before[i] {
			return "", "", &domain.SnapshotGuardError{Path: path, Detail: "file changed during snapshot; retry"}
		}
	}
	return tree, sourceTree, nil
}

func (s *Store) makeIndexCommand(ctx context.Context, repo, indexDir string) func(args ...string) *exec.Cmd {
	indexFile := "GIT_INDEX_FILE=" + filepath.Join(indexDir, "index")
	return func(args ...string) *exec.Cmd {
		if args[0] == "add" && s.beforeSnapshotAdd != nil {
			s.beforeSnapshotAdd()
		}
		prefix := []string{"--work-tree=" + repo, "--literal-pathspecs", "-c", "core.filemode=true", "-c", "core.symlinks=true"}
		cmd := s.command(ctx, append(prefix, args...)...)
		cmd.Dir = repo
		cmd.Env = append(cmd.Env, indexFile)
		return cmd
	}
}
