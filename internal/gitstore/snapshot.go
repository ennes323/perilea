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
		optStatusOut, optStatusErr = runGit(cmd, nil)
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

	canUseDelta := elig.canUseDelta
	var statusOut []byte
	if canUseDelta {
		if optStatusErr != nil {
			return result, optStatusErr
		}
		statusOut = optStatusOut
	} else {
		// Match the temporary index even if the source ignores mode changes.
		statusOut, err = runGit(sourceCommand(ctx, repo,
			"-c", "core.filemode=true", "status", "--porcelain=v2", "--branch", "--no-renames", "--untracked-files=all", "-z",
		), nil)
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
		tree, sourceTree, err = s.snapshotWorktreeDelta(ctx, repo, opts, sourceCommit, elig, parsedStatus)
		if err != nil {
			return result, err
		}
	} else {
		tree, sourceTree, err = s.snapshotWorktreeFull(ctx, repo, opts, sourceCommit, elig.tracked, nestedErr)
		if err != nil {
			return result, err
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

type deltaEligibility struct {
	canUseDelta     bool
	tracked         map[string]struct{}
	trackedSymlinks []string
}

func inspectDeltaEligibility(ctx context.Context, repo, gitCommonDir string) (deltaEligibility, error) {
	var elig deltaEligibility
	hasExternalAttrs := hasExternalGitAttributes(gitCommonDir)

	var (
		configSafe bool
		configErr  error
		lsOut      []byte
		lsErr      error
		wg         sync.WaitGroup
	)
	if !hasExternalAttrs {
		wg.Add(1)
		go func() {
			defer wg.Done()
			configSafe, configErr = isConfigDeltaSafe(ctx, repo)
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
		return false
	}
	for line := range bytes.SplitSeq(data, []byte("\n")) {
		trimmed := bytes.TrimSpace(line)
		if len(trimmed) > 0 && trimmed[0] != '#' {
			return true
		}
	}
	return false
}

func isConfigDeltaSafe(ctx context.Context, repo string) (bool, error) {
	out, err := runGit(sourceCommand(ctx, repo, "config", "--get-regexp",
		"^(core\\.(autocrlf|eol|filemode|symlinks|attributesfile|trustctime|checkstat)|filter\\.)"), nil)
	if err != nil {
		if exitCode(err, 1) {
			return true, nil
		}
		return false, err
	}
	single := make(map[string]string)
	for line := range strings.SplitSeq(strings.TrimSuffix(string(out), "\n"), "\n") {
		if line == "" {
			continue
		}
		key, val, _ := strings.Cut(line, " ")
		key = strings.ToLower(key)
		if strings.HasPrefix(key, "filter.") {
			return false, nil
		}
		single[key] = strings.TrimSpace(val)
	}
	if v, ok := single["core.autocrlf"]; ok && !strings.EqualFold(v, "false") && v != "0" {
		return false, nil
	}
	if v, ok := single["core.eol"]; ok && v != "" {
		return false, nil
	}
	if v, ok := single["core.filemode"]; ok && (strings.EqualFold(v, "false") || v == "0") {
		return false, nil
	}
	if v, ok := single["core.symlinks"]; ok && (strings.EqualFold(v, "false") || v == "0") {
		return false, nil
	}
	if v, ok := single["core.attributesfile"]; ok && v != "" && v != os.DevNull {
		return false, nil
	}
	if v, ok := single["core.trustctime"]; ok && (strings.EqualFold(v, "false") || v == "0") {
		return false, nil
	}
	if v, ok := single["core.checkstat"]; ok && !strings.EqualFold(v, "default") {
		return false, nil
	}
	return true, nil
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

func (s *Store) snapshotWorktreeFull(
	ctx context.Context,
	repo string,
	opts domain.SnapshotOptions,
	sourceCommit string,
	tracked map[string]struct{},
	nestedErr error,
) (tree, sourceTree string, err error) {
	paths, err := snapshotPathsWithTrackedAndNested(ctx, repo, opts, tracked, nestedErr, true)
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
