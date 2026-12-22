package syncer

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"sync"
	"syscall"

	"github.com/ennes323/perilea/internal/domain"
)

type ArtifactRef struct {
	Name string
	Path string
}

type DiscoveredFile struct {
	Name      string
	RelPath   string
	AbsPath   string
	SHA256    string
	SizeBytes int64
}

var DefaultResultFiles = []string{"results.json", "metrics.json", "results.csv"}

type outputIdentity struct {
	device uint64
	inode  uint64
}

type outputDigest struct {
	once sync.Once
	hash string
	size int64
	err  error
}

type outputHashes struct {
	mu      sync.Mutex
	digests map[outputIdentity]*outputDigest
}

func (c *outputHashes) hash(ctx context.Context, info fs.FileInfo, reader io.Reader) (string, int64, error) {
	stat := info.Sys().(*syscall.Stat_t)
	key := outputIdentity{uint64(stat.Dev), uint64(stat.Ino)}
	c.mu.Lock()
	result := c.digests[key]
	if result == nil {
		result = &outputDigest{}
		c.digests[key] = result
	}
	c.mu.Unlock()
	result.once.Do(func() {
		result.hash, result.size, result.err = hashReader(ctx, reader)
	})
	return result.hash, result.size, result.err
}

// ScanRunOutputs hashes the declared results and artifacts. A result list that is empty selects
// DefaultResultFiles. Each entry fails alone: a result or artifact that is missing is skipped, and one
// that is unsafe adds an error but does not hide the valid outputs, which are returned with the joined errors.
func ScanRunOutputs(ctx context.Context, outDir string, resultFiles []string, artifacts []ArtifactRef) (foundResults []DiscoveredFile, foundArtifacts []DiscoveredFile, err error) {
	if len(resultFiles) == 0 {
		resultFiles = DefaultResultFiles
	}
	absolute, err := filepath.Abs(outDir)
	if err != nil {
		return nil, nil, err
	}
	root, err := os.OpenRoot(absolute)
	if err != nil && !errors.Is(err, fs.ErrNotExist) {
		return nil, nil, err
	}
	if root != nil {
		defer root.Close()
	}

	type scanResult struct {
		file DiscoveredFile
		ok   bool
		err  error
		done bool
	}
	results := make([]scanResult, len(resultFiles)+len(artifacts))
	hashes := outputHashes{digests: make(map[outputIdentity]*outputDigest)}
	parallelFor(ctx, len(results), 4, func(i int) {
		var name, path string
		if i < len(resultFiles) {
			path = resultFiles[i]
			name = path
		} else {
			artifact := artifacts[i-len(resultFiles)]
			name, path = artifact.Name, artifact.Path
		}
		file, ok, err := scanOutput(ctx, root, absolute, name, path, &hashes)
		results[i] = scanResult{file: file, ok: ok, err: err, done: ctx.Err() == nil}
	})

	var failures []error
	for i, result := range results {
		if !result.done {
			return foundResults, foundArtifacts, ctx.Err()
		}
		if result.err != nil {
			failures = append(failures, result.err)
		} else if result.ok {
			if i < len(resultFiles) {
				foundResults = append(foundResults, result.file)
			} else {
				foundArtifacts = append(foundArtifacts, result.file)
			}
		}
	}
	return foundResults, foundArtifacts, errors.Join(failures...)
}

func scanOutput(ctx context.Context, root *os.Root, outDir, name, path string, hashes *outputHashes) (DiscoveredFile, bool, error) {
	if err := ctx.Err(); err != nil {
		return DiscoveredFile{}, false, err
	}
	relative, err := localPath(path)
	if err != nil {
		return DiscoveredFile{}, false, err
	}
	if root == nil {
		return DiscoveredFile{}, false, nil
	}
	info, err := root.Stat(relative)
	var file *os.File
	if err == nil {
		if !info.Mode().IsRegular() {
			return DiscoveredFile{}, false, nil
		}
		file, err = root.OpenFile(relative, os.O_RDONLY|syscall.O_NONBLOCK, 0)
	}
	if errors.Is(err, fs.ErrNotExist) || errors.Is(err, syscall.ENOTDIR) {
		return DiscoveredFile{}, false, nil
	}
	if err != nil {
		// os.Root reports an escape as a path error without an errno.
		var errno syscall.Errno
		if errors.As(err, &errno) && errno != syscall.ELOOP {
			return DiscoveredFile{}, false, err
		}
		return DiscoveredFile{}, false, fmt.Errorf("%w: output %q: %w", domain.ErrInvalidArgument, path, err)
	}
	defer file.Close()
	info, err = file.Stat()
	if err != nil {
		return DiscoveredFile{}, false, err
	}
	if !info.Mode().IsRegular() {
		return DiscoveredFile{}, false, nil
	}
	digest, size, err := hashes.hash(ctx, info, file)
	if err != nil {
		return DiscoveredFile{}, false, fmt.Errorf("hash output %q: %w", path, err)
	}
	return DiscoveredFile{
		Name:      name,
		RelPath:   filepath.ToSlash(relative),
		AbsPath:   filepath.Join(outDir, relative),
		SHA256:    digest,
		SizeBytes: size,
	}, true, nil
}
