package worker

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/ennes323/perilea/internal/domain"
	"github.com/ennes323/perilea/internal/transport"
)

func (w *Worker) LogsTail(ctx context.Context, id string, req transport.LogsTailRequest) (transport.LogsTailResponse, error) {
	response := transport.LogsTailResponse{RunID: id, Lines: []string{}}
	dir, err := w.runDir(id)
	if err != nil {
		return response, err
	}
	var accept func([]byte) bool
	if req.Grep != "" {
		re, err := regexp.Compile(req.Grep)
		if err != nil {
			return response, fmt.Errorf("%w: grep: %v", domain.ErrInvalidArgument, err)
		}
		accept = re.Match
	}
	// Read the status before the log, so a terminal status never comes with lines still missing.
	state, statusErr := readRunState(dir, id)
	if statusErr == nil {
		response.RunStatus = state.Status
	}
	log, info, err := openRunFile(dir, logFile)
	if errors.Is(err, domain.ErrNotFound) {
		return response, statusErr
	}
	if err != nil {
		return response, err
	}
	defer log.Close()
	limit := req.TailLines
	if limit <= 0 {
		limit = 100
	}
	response.TotalBytes = info.Size()
	scan := int64(maxLogTailScanBytes)
	if after := req.AfterOffset; after > 0 && after <= info.Size() {
		if after == info.Size() {
			return response, nil
		}
		after, err = skipDeliveredTerminator(log, after)
		if err != nil {
			return response, err
		}
		// A zero bound means no bound to tailLogBounded.
		if scan = min(scan, info.Size()-after); scan == 0 {
			return response, nil
		}
	}
	response.Lines, response.LineOffsets, err = tailLogBounded(ctx, log, info.Size(), min(limit, 10_000), scan, accept)
	return response, err
}

// skipDeliveredTerminator moves past a newline that only ends a line an earlier call returned
// before the newline was written. Without it that newline reads as an empty line.
func skipDeliveredTerminator(file *os.File, offset int64) (int64, error) {
	var around [2]byte
	if _, err := file.ReadAt(around[:], offset-1); err != nil {
		return 0, err
	}
	if around[0] != '\n' && around[1] == '\n' {
		offset++
	}
	return offset, nil
}

const (
	maxLogTailScanBytes = 16 << 20
	logChunkBytes       = 64 << 10
)

var logChunks = sync.Pool{New: func() any { return new([logChunkBytes]byte) }}

// tailLogBounded reads backwards from end, scanning at most maxScanBytes when positive.
// accept must not keep the line it is given.
func tailLogBounded(ctx context.Context, file *os.File, end int64, limit int, maxScanBytes int64, accept func([]byte) bool) ([]string, []int64, error) {
	floor := int64(0)
	if maxScanBytes > 0 && end > maxScanBytes {
		floor = end - maxScanBytes
	}
	lines := make([]string, 0, min(limit, 100))
	var offsets []int64
	lineEnd := end
	var fragments [][]byte // Later parts of the current line, last part first.
	emit := func(raw []byte) {
		if len(fragments) > 0 {
			fragments = append(fragments, raw)
			slices.Reverse(fragments)
			raw = bytes.Join(fragments, nil)
			fragments = fragments[:0]
		}
		lineEnd -= int64(len(raw))
		line := bytes.TrimSuffix(raw, []byte("\r"))
		if accept == nil || accept(line) {
			lines = append(lines, string(line))
			offsets = append(offsets, lineEnd)
		}
		lineEnd-- // separator before the current line
	}

	block := logChunks.Get().(*[logChunkBytes]byte)
	defer logChunks.Put(block)
	chunk := int64(logChunkBytes)
	if limit == 1 {
		chunk = 4 << 10 // The last line alone is usually short.
	}
	for offset := end; offset > floor && len(lines) < limit; chunk = logChunkBytes {
		if err := ctx.Err(); err != nil {
			return nil, nil, err
		}
		start := max(floor, offset-chunk)
		data := block[:offset-start]
		if _, err := file.ReadAt(data, start); err != nil {
			return nil, nil, err
		}
		if offset == end && data[len(data)-1] == '\n' {
			data = data[:len(data)-1] // A final newline terminates the preceding line.
			lineEnd--
		}
		for len(lines) < limit {
			i := bytes.LastIndexByte(data, '\n')
			if i < 0 {
				break
			}
			emit(data[i+1:])
			data = data[:i]
		}
		if len(lines) < limit {
			if start == floor {
				emit(data)
			} else {
				fragments = append(fragments, bytes.Clone(data))
			}
		}
		offset = start
	}
	slices.Reverse(lines)
	slices.Reverse(offsets)
	return lines, offsets, nil
}

func validateRunFilePath(relPath string) error {
	if !filepath.IsLocal(relPath) || strings.ContainsRune(relPath, 0) || filepath.Clean(relPath) == "." {
		return fmt.Errorf("%w: unsafe file path %q", domain.ErrInvalidArgument, relPath)
	}
	for part := range strings.SplitSeq(relPath, string(filepath.Separator)) {
		if part == ".." {
			return fmt.Errorf("%w: unsafe file path %q", domain.ErrInvalidArgument, relPath)
		}
	}
	return nil
}

func (w *Worker) FetchRunFile(ctx context.Context, id, relPath string, dst io.Writer) error {
	if err := validateRunFilePath(relPath); err != nil {
		return err
	}
	dir, err := w.runDir(id)
	if err != nil {
		return err
	}
	file, _, err := openRunFile(dir, relPath)
	if err != nil {
		return err
	}
	defer file.Close()
	_, err = io.Copy(dst, contextReader{ctx: ctx, Reader: file})
	return err
}

func (w *Worker) DeleteRunOutputs(ctx context.Context, runID string, req transport.DeleteRunOutputsRequest) (transport.DeleteRunOutputsResponse, error) {
	response := transport.DeleteRunOutputsResponse{RunID: runID}
	if !validRunID(runID) {
		return response, fmt.Errorf("%w: invalid run ID %q", domain.ErrInvalidArgument, runID)
	}
	keep := make(map[string]bool, len(req.KeepPaths))
	for _, rel := range req.KeepPaths {
		if err := validateOutputRelPath(rel); err != nil {
			return response, err
		}
		local, err := filepath.Localize(rel)
		if err != nil {
			return response, fmt.Errorf("%w: invalid keep path %q: %v", domain.ErrInvalidArgument, rel, err)
		}
		keep[local] = true
	}

	runs, err := os.OpenRoot(w.runsDir)
	if errors.Is(err, os.ErrNotExist) {
		return response, nil
	}
	if err != nil {
		return response, err
	}
	defer runs.Close()
	info, err := runs.Lstat(runID)
	if errors.Is(err, os.ErrNotExist) {
		return response, nil
	}
	if err != nil {
		return response, err
	}
	if !info.IsDir() {
		return response, fmt.Errorf("%w: run path is not a directory: %q", domain.ErrInvalidArgument, runID)
	}

	lock, _ := w.runLocks.LoadOrStore(runID, &sync.Mutex{})
	runLock := lock.(*sync.Mutex)
	runLock.Lock()
	defer runLock.Unlock()
	if err := ctx.Err(); err != nil {
		return response, err
	}
	root, err := openOutputDirectory(runs, runID, info)
	if err != nil {
		return response, err
	}
	defer root.Close()
	state, exit, err := readRunIn(root, runID)
	if err != nil {
		return response, err
	}
	if !state.Status.IsTerminal() {
		return response, fmt.Errorf("%w: run %q is active (%s)", domain.ErrConflict, runID, state.Status)
	}

	if exit != nil {
		if _, ok := w.scanRunOutputsAsync(ctx, runID, root.Name(), time.Now().Add(probeOutputWaitMax)); !ok {
			return response, fmt.Errorf("%w: output scan incomplete for run %q", domain.ErrConflict, runID)
		}
	}

	retained, err := expandKeepSymlinkTargets(root, filepath.Join(w.runsDir, runID), keep)
	if err != nil {
		return response, err
	}
	for path := range keep {
		top, _, nested := strings.Cut(path, string(filepath.Separator))
		if nested && (top == "out" || top == "work") {
			continue
		}
		if _, err := root.Lstat(path); err == nil {
			response.PreservedPaths = append(response.PreservedPaths, filepath.ToSlash(path))
		} else if !errors.Is(err, os.ErrNotExist) && !errors.Is(err, syscall.ENOTDIR) {
			return response, err
		}
	}
	for _, name := range []string{"out", "work"} {
		info, err := root.Lstat(name)
		if errors.Is(err, os.ErrNotExist) {
			continue
		}
		if err != nil {
			return response, err
		}
		if !info.IsDir() {
			continue
		}
		sub, err := openOutputDirectory(root, name, info)
		if err != nil {
			return response, err
		}
		_, err = pruneRunOutputDir(ctx, sub, name, keep, retained, &response)
		sub.Close()
		if err != nil {
			return response, err
		}
	}
	w.logTails.Delete(runID)
	slices.Sort(response.PreservedPaths)
	response.PreservedPaths = slices.Compact(response.PreservedPaths)
	return response, nil
}

func expandKeepSymlinkTargets(root *os.Root, runDir string, requested map[string]bool) (map[string]bool, error) {
	retained := make(map[string]bool, len(requested))
	runDirAbs, err := filepath.Abs(runDir)
	if err != nil {
		return nil, err
	}
	// Cache each symlink's destination without the caller's remaining suffix.
	// An empty destination marks a cycle in progress or an unreachable target.
	visited := make(map[string]string)
	const sep = string(filepath.Separator)
	var resolve func(string, string) (string, error)
	resolve = func(dir, path string) (string, error) {
		for part := range strings.SplitSeq(path, sep) {
			switch part {
			case "", ".":
				continue
			case "..":
				if dir == "." {
					return "", nil // Do not cross the run boundary.
				}
				info, err := root.Lstat(dir)
				if err != nil {
					return "", err
				}
				if !info.IsDir() {
					return "", nil // A regular file followed by /.. is dangling.
				}
				// The link needs this directory even if pruning empties it.
				if _, exists := retained[dir]; !exists {
					retained[dir] = false
				}
				dir = filepath.Dir(dir)
				continue
			}
			name := filepath.Join(dir, part)
			info, err := root.Lstat(name)
			if errors.Is(err, os.ErrNotExist) || errors.Is(err, syscall.ENOTDIR) {
				return "", nil
			}
			if err != nil {
				return "", err
			}
			if info.Mode()&os.ModeSymlink == 0 {
				dir = name
				continue
			}
			retained[name] = true
			dest, seen := visited[name]
			if !seen {
				visited[name] = ""
				target, err := root.Readlink(name)
				if err != nil {
					return "", err
				}
				// Strip only the root prefix. Cleaning the suffix would apply
				// ".." before resolving any intervening directory aliases.
				if filepath.IsAbs(target) {
					if target == runDirAbs {
						target = "."
					} else {
						var inside bool
						target, inside = strings.CutPrefix(target, runDirAbs+sep)
						if !inside {
							return "", nil
						}
					}
					dir = "."
				}
				dest, err = resolve(dir, target)
				if err != nil {
					return "", err
				}
				visited[name] = dest
			}
			if dest == "" {
				return "", nil
			}
			dir = dest
		}
		return dir, nil
	}
	for path := range requested {
		retained[path] = true
		dest, err := resolve(".", path)
		if err != nil {
			return nil, err
		}
		if dest != "" {
			retained[dest] = true
		}
	}
	return retained, nil
}

func openOutputDirectory(parent *os.Root, name string, expected os.FileInfo) (*os.Root, error) {
	dir, err := parent.OpenRoot(name)
	if err != nil {
		return nil, err
	}
	// An in-root symlink can redirect OpenRoot to a directory outside the output tree.
	info, err := dir.Stat(".")
	if err == nil && os.SameFile(info, expected) {
		return dir, nil
	}
	dir.Close()
	if err != nil {
		return nil, err
	}
	return nil, fmt.Errorf("%w: directory %q changed during output cleanup", domain.ErrConflict, name)
}

func pruneRunOutputDir(ctx context.Context, dir *os.Root, relDir string, requested, retained map[string]bool, response *transport.DeleteRunOutputsResponse) (bool, error) {
	entries, err := readDirUnsorted(dir)
	if err != nil {
		return false, err
	}
	preserved := false
	for _, entry := range entries {
		if err := ctx.Err(); err != nil {
			return false, err
		}
		name := entry.Name()
		rel := filepath.Join(relDir, name)
		info, err := dir.Lstat(name)
		if err != nil {
			return false, err
		}
		if requested[rel] {
			response.PreservedPaths = append(response.PreservedPaths, filepath.ToSlash(rel))
		}
		// A false entry protects only the directory, not its contents.
		keepEntry, keepDir := retained[rel]
		if info.IsDir() {
			if keepEntry {
				preserved = true
				continue
			}
			sub, err := openOutputDirectory(dir, name, info)
			if err != nil {
				return false, err
			}
			keepChild, err := pruneRunOutputDir(ctx, sub, rel, requested, retained, response)
			sub.Close()
			if err != nil {
				return false, err
			}
			keepEntry = keepDir || keepChild
		}
		if keepEntry {
			preserved = true
			continue
		}
		if err := dir.Remove(name); err != nil {
			return false, err
		}
		if info.Mode().IsRegular() || info.Mode()&os.ModeSymlink != 0 {
			response.DeletedFiles++
		}
		if info.Mode().IsRegular() {
			response.ReclaimedBytes += info.Size()
		}
	}
	return preserved, nil
}

func readDirUnsorted(dir *os.Root) ([]os.DirEntry, error) {
	file, err := dir.Open(".")
	if err != nil {
		return nil, err
	}
	defer file.Close()
	return file.ReadDir(-1)
}

type contextReader struct {
	ctx context.Context
	io.Reader
}

func (r contextReader) Read(buf []byte) (int, error) {
	if err := r.ctx.Err(); err != nil {
		return 0, err
	}
	return r.Reader.Read(buf)
}

func openRunFile(dir, relPath string) (*os.File, os.FileInfo, error) {
	root, err := os.OpenRoot(dir)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil, fmt.Errorf("%w: run directory", domain.ErrNotFound)
	}
	if err != nil {
		return nil, nil, err
	}
	defer root.Close()
	return openFileIn(root, relPath)
}

func openFileIn(root *os.Root, relPath string) (*os.File, os.FileInfo, error) {
	file, err := root.OpenFile(relPath, os.O_RDONLY|syscall.O_NONBLOCK, 0)
	if errors.Is(err, os.ErrNotExist) || errors.Is(err, syscall.ENOTDIR) {
		return nil, nil, fmt.Errorf("%w: file %q", domain.ErrNotFound, relPath)
	}
	if err != nil {
		var errno syscall.Errno
		if errors.As(err, &errno) && errno != syscall.ELOOP {
			return nil, nil, err
		}
		return nil, nil, fmt.Errorf("%w: file %q: %w", domain.ErrInvalidArgument, relPath, err)
	}
	info, err := file.Stat()
	if err == nil && info.Mode().IsRegular() {
		return file, info, nil
	}
	file.Close()
	if err != nil {
		return nil, nil, err
	}
	return nil, nil, fmt.Errorf("%w: file %q is not regular", domain.ErrInvalidArgument, relPath)
}
