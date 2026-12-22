package syncer

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
)

type MetaFinding struct {
	RelPath string `json:"rel_path"`
	Line    int    `json:"line"`
	Needle  string `json:"needle"`
	Kind    string `json:"kind"`
}

const (
	metaFindingLimit  = 20
	metaFileSizeLimit = 64 << 20
	metaBufferSize    = 256 << 10
)

var metaReaders = sync.Pool{New: func() any { return bufio.NewReaderSize(nil, metaBufferSize) }}

func ScanDatasetMeta(ctx context.Context, root string, entries []ManifestEntry, needles []string) ([]MetaFinding, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	absRoot, err := filepath.Abs(root)
	if err != nil {
		return nil, err
	}
	walkRoot, err := filepath.EvalSymlinks(absRoot)
	if err != nil {
		return nil, err
	}
	dir, err := os.OpenRoot(walkRoot)
	if err != nil {
		return nil, err
	}
	defer dir.Close()

	var search [][]byte
	for _, needle := range needles {
		if needle != "" {
			search = append(search, []byte(needle))
		}
	}
	var candidates []int
	for i, entry := range entries {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if entry.Symlink {
			candidates = append(candidates, i)
		} else if len(search) > 0 && entry.Size <= metaFileSizeLimit && strings.Count(entry.RelPath, "/") <= 1 {
			switch strings.ToLower(filepath.Ext(entry.RelPath)) {
			case ".yaml", ".yml", ".json", ".txt", ".csv", ".toml", ".cfg", ".ini":
				candidates = append(candidates, i)
			}
		}
	}
	type scanResult struct {
		findings []MetaFinding
		err      error
	}
	var findings []MetaFinding
	var results [32]scanResult
	for len(candidates) > 0 {
		batch := candidates[:min(len(candidates), len(results))]
		parallelFor(ctx, len(batch), 8, func(i int) {
			results[i].findings, results[i].err = scanMetaEntry(ctx, dir, walkRoot, entries[batch[i]], search)
		})
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		for _, result := range results[:len(batch)] {
			if result.err != nil {
				return nil, result.err
			}
			findings = append(findings, result.findings[:min(len(result.findings), metaFindingLimit-len(findings))]...)
			if len(findings) == metaFindingLimit {
				return findings, nil
			}
		}
		candidates = candidates[len(batch):]
	}
	return findings, nil
}

func scanMetaEntry(ctx context.Context, dir *os.Root, walkRoot string, entry ManifestEntry, needles [][]byte) ([]MetaFinding, error) {
	if !entry.Symlink {
		return scanMetaFile(ctx, dir, entry.RelPath, needles)
	}
	name, err := localPath(filepath.FromSlash(entry.RelPath))
	if err != nil {
		return nil, err
	}
	target := entry.LinkTarget
	if target == "" {
		target, err = dir.Readlink(name)
		if err != nil {
			return nil, err
		}
	}
	relative := filepath.Join(filepath.Dir(name), target)
	escapes := filepath.IsAbs(target) || !filepath.IsLocal(relative)
	if !escapes {
		resolved, err := filepath.EvalSymlinks(filepath.Join(walkRoot, name))
		if err == nil {
			resolvedRel, err := filepath.Rel(walkRoot, resolved)
			escapes = err != nil || !filepath.IsLocal(resolvedRel)
		}
	}
	if escapes {
		return []MetaFinding{{RelPath: entry.RelPath, Needle: target, Kind: "escaping_symlink"}}, nil
	}
	return nil, nil
}

func scanMetaFile(ctx context.Context, dir *os.Root, relPath string, needles [][]byte) ([]MetaFinding, error) {
	file, err := dir.OpenFile(filepath.FromSlash(relPath), os.O_RDONLY|syscall.O_NONBLOCK, 0)
	if err != nil {
		return nil, err
	}
	defer file.Close()
	info, err := file.Stat()
	if err != nil {
		return nil, err
	}
	if !info.Mode().IsRegular() || info.Size() > metaFileSizeLimit {
		return nil, nil
	}

	reader := metaReaders.Get().(*bufio.Reader)
	reader.Reset(contextReader{ctx, file})
	defer func() {
		reader.Reset(nil)
		metaReaders.Put(reader)
	}()
	var findings []MetaFinding
	line := 1
	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		chunk, err := reader.Peek(metaBufferSize)
		if err != nil && !errors.Is(err, io.EOF) {
			return nil, fmt.Errorf("scan dataset metadata %q: %w", relPath, err)
		}
		if len(chunk) == 0 {
			return findings, nil
		}
		eof := errors.Is(err, io.EOF)
		size := len(chunk)
		if !eof {
			size = bytes.LastIndexByte(chunk, '\n') + 1
		}
		if size == 0 {
			findings, eof, err = scanLongMetaLine(reader, relPath, needles, findings, line)
			if err != nil {
				return nil, fmt.Errorf("scan dataset metadata %q: %w", relPath, err)
			}
			line++
		} else {
			findings, line = scanMetaLines(chunk[:size], relPath, needles, findings, line)
			_, _ = reader.Discard(size)
		}
		if len(findings) == metaFindingLimit || eof {
			return findings, nil
		}
	}
}

func scanLongMetaLine(reader *bufio.Reader, relPath string, needles [][]byte, findings []MetaFinding, line int) ([]MetaFinding, bool, error) {
	overlap := 0
	for _, needle := range needles {
		overlap = max(overlap, len(needle))
	}
	matched := make([]bool, len(needles))
	var tail []byte
	var length int
	var endErr error
	for {
		part, err := reader.ReadSlice('\n')
		length += len(part)
		if length > metaFileSizeLimit+1 {
			return nil, false, errors.New("line too long")
		}
		block := append(tail, part...)
		content := block
		if err == bufio.ErrBufferFull {
			// Hold the last byte back until we know whether it is a trailing carriage return.
			content = content[:len(content)-1]
		} else {
			content = bytes.TrimSuffix(bytes.TrimSuffix(content, []byte{'\n'}), []byte{'\r'})
		}
		for i, needle := range needles {
			matched[i] = matched[i] || bytes.Index(content, needle) >= 0
		}
		if err != bufio.ErrBufferFull {
			endErr = err
			break
		}
		n := min(overlap, len(block))
		copy(block[:n], block[len(block)-n:])
		tail = block[:n]
	}
	if endErr != nil && !errors.Is(endErr, io.EOF) {
		return nil, false, endErr
	}
	for i, needle := range needles {
		if matched[i] {
			findings = append(findings, MetaFinding{RelPath: relPath, Line: line, Needle: string(needle), Kind: "absolute_path"})
			if len(findings) == metaFindingLimit {
				break
			}
		}
	}
	return findings, errors.Is(endErr, io.EOF), nil
}

func scanMetaLines(chunk []byte, relPath string, needles [][]byte, findings []MetaFinding, line int) ([]MetaFinding, int) {
	match := false
	for _, needle := range needles {
		if bytes.Index(chunk, needle) >= 0 {
			match = true
			break
		}
	}
	if !match {
		return findings, line + bytes.Count(chunk, []byte{'\n'})
	}
	for len(chunk) > 0 {
		content, rest, _ := bytes.Cut(chunk, []byte{'\n'})
		content = bytes.TrimSuffix(content, []byte{'\r'})
		for _, needle := range needles {
			if bytes.Index(content, needle) >= 0 {
				findings = append(findings, MetaFinding{RelPath: relPath, Line: line, Needle: string(needle), Kind: "absolute_path"})
				if len(findings) == metaFindingLimit {
					return findings, line
				}
			}
		}
		line++
		chunk = rest
	}
	return findings, line
}
