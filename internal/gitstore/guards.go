package gitstore

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"

	"github.com/ennes323/perilea/internal/domain"
)

const (
	minLFSPointerBytes = 59
	maxLFSPointerBytes = 1024
)

var (
	utf8BOM          = []byte("\xef\xbb\xbf")
	lfsVersionPrefix = []byte("version https://")
	lfsVersionV1     = []byte("version https://git-lfs.github.com/spec/v1")
	lfsVersionHawser = []byte("version https://hawser.github.com/spec/v1")
	lfsOIDPrefix     = []byte("oid sha256:")
	lfsSizePrefix    = []byte("size ")
)

type worktreeGuardState struct {
	repo     string
	dirFS    fs.FS
	dirValid map[string]bool
	maxFile  int64
	maxTotal int64
	total    int64
	ptrBuf   [maxLFSPointerBytes]byte
}

func newWorktreeGuardState(repo string, opts domain.SnapshotOptions) *worktreeGuardState {
	maxFile := opts.MaxUntrackedFileBytes
	if maxFile <= 0 {
		maxFile = domain.DefaultMaxUntrackedFileBytes
	}
	maxTotal := opts.MaxUntrackedTotalBytes
	if maxTotal <= 0 {
		maxTotal = domain.DefaultMaxUntrackedTotalBytes
	}
	return &worktreeGuardState{
		repo:     repo,
		dirValid: make(map[string]bool),
		maxFile:  maxFile,
		maxTotal: maxTotal,
	}
}

func (g *worktreeGuardState) checkPath(ctx context.Context, path string, untracked bool) (bool, error) {
	info, err := worktreeFileCached(g.repo, path, g.dirValid)
	if err != nil {
		return false, err
	}
	if info == nil || info.IsDir() {
		return false, nil
	}
	fullPath := filepath.Join(g.repo, filepath.FromSlash(path))
	switch mode := info.Mode(); {
	case mode&os.ModeSymlink != 0:
		target, err := os.Readlink(fullPath)
		if err != nil {
			return false, err
		}
		if g.dirFS == nil {
			g.dirFS = os.DirFS(g.repo)
		}
		// Snapshots must be portable across extraction directories and hosts,
		// so absolute symlinks are rejected consistently with ExtractTreeTar.
		if err := domain.CheckConfinedSymlink(path, target, domain.FSLinkReader(g.dirFS)); err != nil {
			if errors.Is(err, domain.ErrSymlinkEscapesRepo) {
				return false, &domain.SnapshotGuardError{Kind: domain.ErrSymlinkEscapesRepo, Path: path, Detail: target}
			}
			return false, err
		}
	case mode.IsRegular():
		size := info.Size()
		if untracked {
			if err := g.checkUntrackedSize(path, size); err != nil {
				return false, err
			}
		}
		if size >= minLFSPointerBytes && size <= maxLFSPointerBytes {
			content, err := readPointerCandidate(fullPath, g.ptrBuf[:])
			if err != nil {
				return false, err
			}
			if isLFSPointer(content) {
				return false, &domain.SnapshotGuardError{Kind: domain.ErrLFSPointerUnsupported, Path: path}
			}
		}
	default:
		return false, fmt.Errorf("%w: unsupported worktree file type at %q", domain.ErrInvalidArgument, path)
	}
	if path == ".gitmodules" {
		_, err := runGit(sourceCommand(ctx, g.repo, "config", "--no-includes", "--file", fullPath,
			"--name-only", "--get-regexp", "^submodule\\."), nil)
		switch {
		case err == nil:
			return false, submoduleGuard(path)
		case !exitCode(err, 1):
			return false, err
		}
	}
	return true, nil
}

func (g *worktreeGuardState) checkUntrackedSize(path string, size int64) error {
	if size > g.maxFile {
		return &domain.SnapshotGuardError{
			Kind: domain.ErrUntrackedFileTooLarge, Path: path,
			Detail: fmt.Sprintf("%d bytes exceeds the %d-byte file limit", size, g.maxFile),
		}
	}
	if size > g.maxTotal-g.total {
		return &domain.SnapshotGuardError{
			Kind: domain.ErrUntrackedTotalTooLarge, Path: path,
			Detail: fmt.Sprintf("adding %d bytes to %d exceeds the %d-byte total limit", size, g.total, g.maxTotal),
		}
	}
	g.total += size
	return nil
}

func snapshotPaths(ctx context.Context, repo string, opts domain.SnapshotOptions) ([]string, error) {
	return snapshotPathsWithTrackedAndNested(ctx, repo, opts, nil, nil, false)
}

func snapshotPathsWithTrackedAndNested(ctx context.Context, repo string, opts domain.SnapshotOptions, tracked map[string]struct{}, nestedErr error, nestedChecked bool) ([]string, error) {
	paths := make(map[string]bool) // The value marks an untracked path.
	if tracked != nil {
		for path := range tracked {
			paths[path] = false
		}
	} else {
		staged, err := runGit(sourceCommand(ctx, repo, "ls-files", "--stage", "-z"), nil)
		if err != nil {
			return nil, err
		}
		for entry := range strings.SplitSeq(strings.TrimSuffix(string(staged), "\x00"), "\x00") {
			if entry == "" {
				continue
			}
			header, path, ok := strings.Cut(entry, "\t")
			if !ok {
				return nil, fmt.Errorf("invalid git ls-files entry %q", entry)
			}
			if strings.HasPrefix(header, "160000 ") {
				return nil, submoduleGuard(path)
			}
			paths[path] = false
		}
	}
	untracked, err := runGit(sourceCommand(ctx, repo, "ls-files", "--others", "--exclude-standard", "-z"), nil)
	if err != nil {
		return nil, err
	}
	for path := range strings.SplitSeq(strings.TrimSuffix(string(untracked), "\x00"), "\x00") {
		if path == "" {
			continue
		}
		if strings.HasSuffix(path, "/") {
			return nil, submoduleGuard(strings.TrimSuffix(path, "/"))
		}
		if _, isTracked := paths[path]; !isTracked {
			paths[path] = true
		}
	}
	if nestedChecked {
		if nestedErr != nil {
			return nil, nestedErr
		}
	} else {
		if err := checkNestedRepos(ctx, repo); err != nil {
			return nil, err
		}
	}

	sorted := make([]string, 0, len(paths))
	for path := range paths {
		sorted = append(sorted, path)
	}
	slices.Sort(sorted)
	included := sorted[:0]
	guard := newWorktreeGuardState(repo, opts)
	for _, path := range sorted {
		ok, err := guard.checkPath(ctx, path, paths[path])
		if err != nil {
			return nil, err
		}
		if ok {
			included = append(included, path)
		}
	}
	return included, nil
}

func readPointerCandidate(path string, buf []byte) ([]byte, error) {
	file, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer file.Close()
	n, err := io.ReadFull(file, buf)
	if err != nil && !errors.Is(err, io.EOF) && !errors.Is(err, io.ErrUnexpectedEOF) {
		return nil, err
	}
	return buf[:n], nil
}

func isLFSPointer(content []byte) bool {
	if len(content) < minLFSPointerBytes {
		return false
	}
	content = bytes.TrimPrefix(content, utf8BOM)
	if !bytes.HasPrefix(content, lfsVersionPrefix) {
		return false
	}
	nl := bytes.IndexByte(content, '\n')
	if nl < 0 {
		return false
	}
	firstLine := content[:nl]
	if len(firstLine) > 0 && firstLine[len(firstLine)-1] == '\r' {
		firstLine = firstLine[:len(firstLine)-1]
	}
	if !bytes.Equal(firstLine, lfsVersionV1) && !bytes.Equal(firstLine, lfsVersionHawser) {
		return false
	}
	rest := content[nl+1:]
	var hasOID, hasSize bool
	for len(rest) > 0 {
		var line []byte
		if i := bytes.IndexByte(rest, '\n'); i >= 0 {
			line = rest[:i]
			rest = rest[i+1:]
		} else {
			line = rest
			rest = nil
		}
		if bytes.HasPrefix(line, lfsOIDPrefix) {
			hasOID = true
		} else if bytes.HasPrefix(line, lfsSizePrefix) {
			hasSize = true
		}
		if hasOID && hasSize {
			return true
		}
	}
	return false
}

type pathOID struct {
	path string
	oid  string
}

func (s *Store) checkTreeGuards(ctx context.Context, tree string) error {
	return s.inspectTree(ctx, tree, nil)
}

// Git can read different bytes than checkPath saw, or expand a file path
// replaced by a directory during git add -f. Validate the resulting objects
// and apply this request's untracked limits even for a previously seen tree.
func (s *Store) checkBuiltTree(ctx context.Context, tree string, opts domain.SnapshotOptions, tracked map[string]struct{}, sortedAdds []string) error {
	guard := newWorktreeGuardState("", opts)
	return s.inspectTree(ctx, tree, func(path string, size int64) error {
		if _, ok := tracked[path]; ok {
			return nil
		}
		if _, ok := slices.BinarySearch(sortedAdds, path); !ok {
			return &domain.SnapshotGuardError{Path: path, Detail: "unexpected path added during snapshot"}
		}
		return guard.checkUntrackedSize(path, size)
	})
}

func (s *Store) inspectTree(ctx context.Context, tree string, checkPath func(string, int64) error) error {
	if checkPath == nil && s.isTreeValidated(tree) {
		return nil
	}
	out, err := runGit(s.command(ctx, "ls-tree", "-r", "-l", "-z", tree), nil)
	if err != nil {
		return err
	}
	var (
		gitmodulesOID  string
		symlinkEntries []pathOID
		lfsEntries     []pathOID
		uniqueOIDs     []string
		queuedOIDs     = make(map[string]struct{})
		needContent    = make(map[string]bool)
		needLFS        = make(map[string]bool)
	)
	queueOID := func(oid string, wantContent, wantLFS bool) {
		if wantContent {
			needContent[oid] = true
		}
		if wantLFS {
			needLFS[oid] = true
		}
		if _, exists := queuedOIDs[oid]; !exists {
			queuedOIDs[oid] = struct{}{}
			uniqueOIDs = append(uniqueOIDs, oid)
		}
	}
	for entry := range strings.SplitSeq(strings.TrimSuffix(string(out), "\x00"), "\x00") {
		if entry == "" {
			continue
		}
		header, path, ok := strings.Cut(entry, "\t")
		if !ok {
			return fmt.Errorf("invalid git ls-tree entry %q", entry)
		}
		fields := strings.Fields(header)
		if len(fields) < 4 {
			return fmt.Errorf("invalid git ls-tree header %q", header)
		}
		mode, oid, sizeStr := fields[0], fields[2], fields[3]
		var size int64 // Only regular files count toward untracked limits.
		switch mode {
		case "160000":
			return submoduleGuard(path)
		case "120000":
			symlinkEntries = append(symlinkEntries, pathOID{path: path, oid: oid})
			queueOID(oid, true, false)
		case "100644", "100755":
			size, err = strconv.ParseInt(sizeStr, 10, 64)
			if err != nil {
				return fmt.Errorf("parse blob size for %q: %w", path, err)
			}
			if path == ".gitmodules" {
				gitmodulesOID = oid
			}
			if size >= minLFSPointerBytes && size <= maxLFSPointerBytes {
				lfsEntries = append(lfsEntries, pathOID{path: path, oid: oid})
				queueOID(oid, false, true)
			}
		}
		if checkPath != nil {
			if err := checkPath(path, size); err != nil {
				return err
			}
		}
	}

	if gitmodulesOID != "" {
		if err := s.checkGitmodulesBlobOID(ctx, gitmodulesOID, ".gitmodules"); err != nil {
			return err
		}
	}

	var (
		symlinkTargets map[string]string
		lfsOIDs        map[string]bool
	)
	if len(uniqueOIDs) > 0 {
		symlinkTargets, lfsOIDs, err = s.batchInspectBlobs(ctx, uniqueOIDs, needContent, needLFS)
		if err != nil {
			return err
		}
	}

	for _, entry := range lfsEntries {
		if lfsOIDs[entry.oid] {
			return &domain.SnapshotGuardError{Kind: domain.ErrLFSPointerUnsupported, Path: entry.path}
		}
	}

	if len(symlinkEntries) > 0 {
		symlinks := make(map[string]string, len(symlinkEntries))
		paths := make([]string, 0, len(symlinkEntries))
		for _, entry := range symlinkEntries {
			symlinks[entry.path] = symlinkTargets[entry.oid]
			paths = append(paths, entry.path)
		}
		slices.Sort(paths)
		for _, path := range paths {
			target := symlinks[path]
			if err := domain.CheckConfinedSymlink(path, target, func(p string) (string, error) {
				return symlinks[filepath.ToSlash(p)], nil
			}); err != nil {
				if errors.Is(err, domain.ErrSymlinkEscapesRepo) {
					return &domain.SnapshotGuardError{Kind: domain.ErrSymlinkEscapesRepo, Path: path, Detail: target}
				}
				return err
			}
		}
	}

	s.markTreeValidated(tree)
	return nil
}

func (s *Store) batchInspectBlobs(
	ctx context.Context,
	oids []string,
	needContent map[string]bool,
	needLFS map[string]bool,
) (map[string]string, map[string]bool, error) {
	subCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	cmd := s.command(subCtx, "cat-file", "--batch")
	stdin, err := cmd.StdinPipe()
	if err != nil {
		return nil, nil, err
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return nil, nil, err
	}
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	if err := cmd.Start(); err != nil {
		return nil, nil, err
	}

	writeErrCh := make(chan error, 1)
	go func() {
		bw := bufio.NewWriterSize(stdin, 64*1024)
		var werr error
		for _, oid := range oids {
			if _, werr = bw.WriteString(oid); werr != nil {
				break
			}
			if werr = bw.WriteByte('\n'); werr != nil {
				break
			}
		}
		if werr == nil {
			werr = bw.Flush()
		}
		closeErr := stdin.Close()
		if werr == nil {
			werr = closeErr
		}
		writeErrCh <- werr
	}()

	var symlinkTargets map[string]string
	if len(needContent) > 0 {
		symlinkTargets = make(map[string]string, len(needContent))
	}
	var lfsOIDs map[string]bool

	br := bufio.NewReaderSize(stdout, 64*1024)
	var scratch [maxLFSPointerBytes]byte
	var readErr error

	for _, wantOID := range oids {
		headerLine, err := br.ReadString('\n')
		if err != nil {
			readErr = fmt.Errorf("read git cat-file --batch header for %s: %w", wantOID, err)
			break
		}
		headerLine = strings.TrimSuffix(headerLine, "\n")
		fields := strings.Fields(headerLine)
		if len(fields) == 2 && fields[1] == "missing" {
			readErr = fmt.Errorf("git cat-file --batch: missing object %s", fields[0])
			break
		}
		if len(fields) != 3 {
			readErr = fmt.Errorf("unexpected git cat-file --batch header %q", headerLine)
			break
		}
		gotOID := fields[0]
		size, err := strconv.ParseInt(fields[2], 10, 64)
		if err != nil || size < 0 {
			readErr = fmt.Errorf("invalid git cat-file --batch size in %q", headerLine)
			break
		}
		wantContent := needContent[gotOID]
		wantLFS := needLFS[gotOID]
		if wantContent {
			buf := make([]byte, size)
			if _, err := io.ReadFull(br, buf); err != nil {
				readErr = fmt.Errorf("read git cat-file --batch blob %s: %w", gotOID, err)
				break
			}
			symlinkTargets[gotOID] = string(buf)
			if wantLFS && size <= maxLFSPointerBytes && isLFSPointer(buf) {
				if lfsOIDs == nil {
					lfsOIDs = make(map[string]bool)
				}
				lfsOIDs[gotOID] = true
			}
		} else if wantLFS && size <= maxLFSPointerBytes {
			buf := scratch[:size]
			if _, err := io.ReadFull(br, buf); err != nil {
				readErr = fmt.Errorf("read git cat-file --batch blob %s: %w", gotOID, err)
				break
			}
			if isLFSPointer(buf) {
				if lfsOIDs == nil {
					lfsOIDs = make(map[string]bool)
				}
				lfsOIDs[gotOID] = true
			}
		} else {
			if _, err := io.CopyN(io.Discard, br, size); err != nil {
				readErr = fmt.Errorf("discard git cat-file --batch blob %s: %w", gotOID, err)
				break
			}
		}
		trail, err := br.ReadByte()
		if err != nil || trail != '\n' {
			readErr = fmt.Errorf("missing trailing newline after git cat-file --batch blob %s", gotOID)
			break
		}
	}

	if readErr != nil {
		cancel()
		_ = stdout.Close()
		<-writeErrCh
		_ = cmd.Wait()
		return nil, nil, readErr
	}

	writeErr := <-writeErrCh
	waitErr := waitGit(cmd, &stderr)
	if waitErr != nil {
		return nil, nil, waitErr
	}
	if writeErr != nil {
		return nil, nil, writeErr
	}
	return symlinkTargets, lfsOIDs, nil
}

func (s *Store) checkGitmodulesBlobOID(ctx context.Context, oid, path string) error {
	_, err := runGit(s.command(ctx, "config", "--no-includes", "--blob", oid,
		"--name-only", "--get-regexp", "^submodule\\."), nil)
	switch {
	case err == nil:
		return submoduleGuard(path)
	case exitCode(err, 1):
		return nil
	default:
		return err
	}
}

// A tracked path below a directory replaced with a symlink is a deletion.
func worktreeFile(repo, path string) (os.FileInfo, error) {
	return worktreeFileCached(repo, path, nil)
}

func worktreeFileCached(repo, path string, dirValid map[string]bool) (os.FileInfo, error) {
	if lastSlash := strings.LastIndexByte(path, '/'); lastSlash >= 0 {
		parent := path[:lastSlash]
		if dirValid != nil {
			if valid, ok := dirValid[parent]; ok {
				if !valid {
					return nil, nil
				}
				goto leaf
			}
		}
		offset := 0
		for {
			idx := strings.IndexByte(parent[offset:], '/')
			var prefix string
			if idx < 0 {
				prefix = parent
			} else {
				prefix = parent[:offset+idx]
			}
			if dirValid != nil {
				if valid, ok := dirValid[prefix]; ok {
					if !valid {
						dirValid[parent] = false
						return nil, nil
					}
					if idx < 0 {
						break
					}
					offset += idx + 1
					continue
				}
			}
			info, err := os.Lstat(filepath.Join(repo, filepath.FromSlash(prefix)))
			if errors.Is(err, os.ErrNotExist) {
				if dirValid != nil {
					dirValid[prefix] = false
					dirValid[parent] = false
				}
				return nil, nil
			}
			if err != nil {
				return nil, err
			}
			if !info.IsDir() {
				if dirValid != nil {
					dirValid[prefix] = false
					dirValid[parent] = false
				}
				return nil, nil
			}
			if dirValid != nil {
				dirValid[prefix] = true
			}
			if idx < 0 {
				break
			}
			offset += idx + 1
		}
	}
leaf:
	info, err := os.Lstat(filepath.Join(repo, filepath.FromSlash(path)))
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	return info, err
}

func submoduleGuard(path string) error {
	return &domain.SnapshotGuardError{Kind: domain.ErrSubmoduleUnsupported, Path: path}
}

func checkNestedRepos(ctx context.Context, repo string) error {
	// Git excludes .git entries even when the containing directory is untracked.
	// Include empty untracked directories when looking for repository markers.
	out, err := runGit(sourceCommand(ctx, repo, "ls-files", "--others", "--exclude-standard", "--directory", "-z"), nil)
	if err != nil {
		return err
	}
	var frontier []string
	for entry := range strings.SplitSeq(strings.TrimSuffix(string(out), "\x00"), "\x00") {
		if !strings.HasSuffix(entry, "/") {
			continue
		}
		frontier = append(frontier, strings.TrimSuffix(entry, "/"))
	}

	// Level-by-level BFS: level 0 dirs from ls-files are already non-ignored;
	// deeper child dirs are batch-checked with one git check-ignore --stdin -z
	// per depth before checking .git markers or descending.
	firstLevel := true
	for len(frontier) > 0 {
		if !firstLevel {
			ignored, err := batchCheckIgnoreDirs(ctx, repo, frontier)
			if err != nil {
				return err
			}
			if len(ignored) > 0 {
				kept := frontier[:0]
				for _, rel := range frontier {
					if _, skip := ignored[rel]; !skip {
						kept = append(kept, rel)
					}
				}
				frontier = kept
			}
		}
		firstLevel = false

		var next []string
		for _, rel := range frontier {
			fullPath := filepath.Join(repo, filepath.FromSlash(rel))
			marker, err := os.Lstat(filepath.Join(fullPath, ".git"))
			if err == nil {
				if marker.IsDir() || marker.Mode().IsRegular() {
					return submoduleGuard(filepath.FromSlash(rel))
				}
			} else if !errors.Is(err, os.ErrNotExist) {
				return err
			}
			entries, err := os.ReadDir(fullPath)
			if err != nil {
				return err
			}
			for _, d := range entries {
				if !d.IsDir() {
					continue
				}
				next = append(next, rel+"/"+d.Name())
			}
		}
		frontier = next
	}
	return nil
}

func batchCheckIgnoreDirs(ctx context.Context, repo string, relDirs []string) (map[string]struct{}, error) {
	var stdin bytes.Buffer
	for _, rel := range relDirs {
		stdin.WriteString(rel)
		stdin.WriteString("/\x00")
	}
	out, err := runGit(sourceCommand(ctx, repo, "check-ignore", "--stdin", "-z"), &stdin)
	if err != nil {
		if exitCode(err, 1) {
			return nil, nil
		}
		return nil, err
	}
	ignored := make(map[string]struct{})
	for entry := range strings.SplitSeq(strings.TrimSuffix(string(out), "\x00"), "\x00") {
		if entry == "" {
			continue
		}
		ignored[strings.TrimSuffix(entry, "/")] = struct{}{}
	}
	return ignored, nil
}
