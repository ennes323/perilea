package gitstore

import (
	"bufio"
	"bytes"
	"context"
	"fmt"
	"io"
	"path"
	"strconv"
	"strings"
	"unicode"

	"github.com/ennes323/perilea/internal/domain"
)

// ReadTreeFile reads a regular file from a snapshot tree, subject to maxBytes.
func (s *Store) ReadTreeFile(ctx context.Context, tree, filePath string, maxBytes int64) ([]byte, error) {
	results, err := s.ReadTreeFiles(ctx, tree, []string{filePath}, maxBytes)
	if err != nil {
		return nil, err
	}
	return results[0].Data, results[0].Err
}

// TreeFileResult contains one requested file or its path-specific error.
type TreeFileResult struct {
	Data []byte
	Err  error
}

// ReadTreeFiles resolves tree once and returns independent results in input
// order. maxBytes applies to each file. A tree or Git failure fails the batch.
func (s *Store) ReadTreeFiles(ctx context.Context, tree string, paths []string, maxBytes int64) ([]TreeFileResult, error) {
	if tree == "" || strings.HasPrefix(tree, "-") || strings.ContainsRune(tree, 0) || strings.IndexFunc(tree, unicode.IsSpace) >= 0 {
		return nil, fmt.Errorf("%w: invalid snapshot tree %q", domain.ErrInvalidArgument, tree)
	}
	if maxBytes <= 0 {
		return nil, fmt.Errorf("%w: maxBytes must be positive", domain.ErrInvalidArgument)
	}
	results := make([]TreeFileResult, len(paths))
	requested := make(map[string][]int)
	var names []string
	for i, p := range paths {
		if p == "" || path.IsAbs(p) || path.Clean(p) != p || p == "." || p == ".." || strings.HasPrefix(p, "../") || strings.HasPrefix(p, "-") || strings.ContainsAny(p, "\x00\\") {
			results[i].Err = fmt.Errorf("%w: invalid snapshot path %q", domain.ErrInvalidArgument, p)
			continue
		}
		if len(requested[p]) == 0 {
			names = append(names, p)
		}
		requested[p] = append(requested[p], i)
	}
	if len(names) == 0 {
		return results, nil
	}
	treeID, err := resolve(s.command(ctx), tree, "tree")
	if err != nil {
		return nil, err
	}
	// -t keeps a directory visible when the caller also asks for a child.
	args := []string{"--literal-pathspecs", "ls-tree", "-t", "-l", "-z", treeID, "--"}
	entries, err := runGit(s.command(ctx, append(args, names...)...), nil)
	if err != nil {
		return nil, err
	}
	var blobs []treeBlob
	for len(entries) > 0 {
		entry, rest, ok := bytes.Cut(entries, []byte{0})
		header, name, tab := bytes.Cut(entry, []byte{'\t'})
		if !ok || !tab {
			return nil, fmt.Errorf("unexpected git ls-tree entry: %q", entry)
		}
		entries = rest
		indexes := requested[string(name)]
		if len(indexes) == 0 {
			continue
		}
		delete(requested, string(name))
		fields := strings.Fields(string(header))
		if len(fields) != 4 {
			return nil, fmt.Errorf("unexpected git ls-tree header: %q", header)
		}
		var pathErr error
		if fields[1] != "blob" || (fields[0] != "100644" && fields[0] != "100755") {
			pathErr = fmt.Errorf("%w: %q is not a regular snapshot file", domain.ErrInvalidArgument, name)
		} else if size, err := strconv.ParseUint(fields[3], 10, 64); err != nil {
			pathErr = fmt.Errorf("parse Git blob size for %q: %w", name, err)
		} else if size > uint64(maxBytes) {
			pathErr = fmt.Errorf("%w: %q exceeds %d bytes", domain.ErrInvalidArgument, name, maxBytes)
		} else {
			blobs = append(blobs, treeBlob{fields[2], int64(size), indexes})
		}
		for _, i := range indexes {
			results[i].Err = pathErr
		}
	}
	for name, indexes := range requested {
		for _, i := range indexes {
			results[i].Err = fmt.Errorf("%w: %q in snapshot tree %q", domain.ErrNotFound, name, tree)
		}
	}
	if len(blobs) > 0 {
		if err := s.readTreeBlobs(ctx, blobs, results); err != nil {
			return nil, err
		}
	}
	return results, nil
}

type treeBlob struct {
	oid     string
	size    int64
	indexes []int
}

func (s *Store) readTreeBlobs(ctx context.Context, blobs []treeBlob, results []TreeFileResult) error {
	var input strings.Builder
	for _, blob := range blobs {
		input.WriteString(blob.oid + "\n")
	}
	cmd := s.command(ctx, "cat-file", "--batch")
	cmd.Stdin = strings.NewReader(input.String())
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return err
	}
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	if err := cmd.Start(); err != nil {
		return err
	}
	readErr := readBatchContents(bufio.NewReader(stdout), blobs, results)
	// A broken frame can leave unread content. Close before waiting for Git.
	_ = stdout.Close()
	waitErr := waitGit(cmd, &stderr)
	if readErr != nil {
		return readErr
	}
	return waitErr
}

func readBatchContents(r *bufio.Reader, blobs []treeBlob, results []TreeFileResult) error {
	for _, blob := range blobs {
		header, err := r.ReadSlice('\n')
		if err != nil {
			return fmt.Errorf("read git cat-file header: %w", err)
		}
		if string(header) != blob.oid+" blob "+strconv.FormatInt(blob.size, 10)+"\n" {
			return fmt.Errorf("unexpected git cat-file header: %q", header)
		}
		data, err := io.ReadAll(io.LimitReader(r, blob.size))
		if err != nil {
			return err
		}
		if end, err := r.ReadByte(); err != nil || end != '\n' || int64(len(data)) != blob.size {
			return fmt.Errorf("invalid git cat-file contents for %s", blob.oid)
		}
		results[blob.indexes[0]].Data = data
		for _, i := range blob.indexes[1:] {
			results[i].Data = bytes.Clone(data)
		}
	}
	return nil
}
