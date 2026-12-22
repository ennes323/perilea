package gitstore

import (
	"context"
	"fmt"
	"io"
	"math"
	"path"
	"strconv"
	"strings"
	"unicode"

	"github.com/ennes323/perilea/internal/domain"
)

// ReadTreeFile reads a regular file from a snapshot tree, subject to maxBytes.
func (s *Store) ReadTreeFile(ctx context.Context, tree, filePath string, maxBytes int64) ([]byte, error) {
	if tree == "" || strings.HasPrefix(tree, "-") || strings.ContainsRune(tree, 0) ||
		strings.IndexFunc(tree, unicode.IsSpace) >= 0 {
		return nil, fmt.Errorf("%w: invalid snapshot tree %q", domain.ErrInvalidArgument, tree)
	}
	if filePath == "" || path.IsAbs(filePath) || path.Clean(filePath) != filePath ||
		filePath == "." || filePath == ".." || strings.HasPrefix(filePath, "../") ||
		strings.HasPrefix(filePath, "-") || strings.ContainsAny(filePath, "\x00\\") {
		return nil, fmt.Errorf("%w: invalid snapshot path %q", domain.ErrInvalidArgument, filePath)
	}
	if maxBytes <= 0 {
		return nil, fmt.Errorf("%w: maxBytes must be positive", domain.ErrInvalidArgument)
	}

	treeID, err := resolve(s.command(ctx), tree, "tree")
	if err != nil {
		return nil, err
	}
	entry, err := runGit(s.command(ctx, "--literal-pathspecs", "ls-tree", "-l", "-z", treeID, "--", filePath), nil)
	if err != nil {
		return nil, err
	}
	if len(entry) == 0 {
		return nil, fmt.Errorf("%w: %q in snapshot tree %q", domain.ErrNotFound, filePath, tree)
	}
	header, name, ok := strings.Cut(string(entry), "\t")
	fields := strings.Fields(header)
	if !ok || name != filePath+"\x00" || len(fields) != 4 {
		return nil, fmt.Errorf("unexpected git ls-tree entry for %q: %q", filePath, entry)
	}
	mode, kind, blobID, sizeStr := fields[0], fields[1], fields[2], fields[3]
	if kind != "blob" || (mode != "100644" && mode != "100755") {
		return nil, fmt.Errorf("%w: %q is not a regular snapshot file", domain.ErrInvalidArgument, filePath)
	}

	size, err := strconv.ParseUint(sizeStr, 10, 64)
	if err != nil {
		return nil, fmt.Errorf("parse Git blob size for %q: %w", filePath, err)
	}
	if size > uint64(maxBytes) {
		return nil, fmt.Errorf("%w: %q exceeds %d bytes", domain.ErrInvalidArgument, filePath, maxBytes)
	}

	cmd := s.command(ctx, "cat-file", "blob", blobID)
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return nil, err
	}
	if err := cmd.Start(); err != nil {
		return nil, err
	}
	data, readErr := io.ReadAll(io.LimitReader(stdout, min(maxBytes, math.MaxInt64-1)+1))
	// Close the pipe before waiting in case the read limit left output unread.
	_ = stdout.Close()
	waitErr := cmd.Wait()
	if int64(len(data)) > maxBytes {
		return nil, fmt.Errorf("%w: %q exceeds %d bytes", domain.ErrInvalidArgument, filePath, maxBytes)
	}
	if readErr != nil {
		return nil, fmt.Errorf("read snapshot file %q: %w", filePath, readErr)
	}
	if waitErr != nil {
		return nil, fmt.Errorf("read snapshot file %q: %w", filePath, waitErr)
	}
	return data, nil
}
