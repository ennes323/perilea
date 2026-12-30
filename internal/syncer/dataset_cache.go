package syncer

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/ennes323/perilea/internal/domain"
)

const datasetIncomingPrefix = ".incoming-"
const datasetDeletingPrefix = ".deleting-"

type Generation struct {
	Name         string
	ManifestHash string
	Path         string
	CompletedAt  time.Time
}

type DatasetCommitExpect struct {
	ManifestPath string
	FileCount    int64
	TotalBytes   int64
}

type DatasetState struct {
	State       string
	Path        string
	StagingPath string
	LinkDest    string
	ErrorKind   string
	Error       string
}

type datasetReadyMarker struct {
	Name         string    `json:"name"`
	ManifestHash string    `json:"manifest_hash"`
	FileCount    int64     `json:"file_count"`
	TotalBytes   int64     `json:"total_bytes"`
	CompletedAt  time.Time `json:"completed_at"`
	LinkDest     string    `json:"link_dest"`
}

type datasetStaging struct {
	linkDest  string
	verifying bool
	mismatch  fs.FileInfo // Identity of the failed attempt, for the next Prepare.
}

type readyVersion struct {
	size, mtimeNS, ctimeNS int64
	device, inode          uint64
}

type cachedGeneration struct {
	version    readyVersion
	generation Generation
}

type DatasetCache struct {
	baseDir string

	// Hold the lock for staging and publication changes only, leaving verification outside it.
	mu       sync.Mutex
	staging  map[string]datasetStaging
	deleting map[string]struct{}
	ready    sync.Map
}

func NewDatasetCache(baseDir string) *DatasetCache {
	return &DatasetCache{
		baseDir:  baseDir,
		staging:  make(map[string]datasetStaging),
		deleting: make(map[string]struct{}),
	}
}

func (c *DatasetCache) generationPath(name, hash string) (string, error) {
	if !domain.ValidAssetName(name) || !lowercaseHex(hash, 64) {
		return "", fmt.Errorf("%w: invalid dataset name or manifest hash", domain.ErrInvalidArgument)
	}
	dir, err := filepath.Abs(filepath.Join(c.baseDir, name))
	if err != nil {
		return "", err
	}
	info, err := os.Lstat(dir)
	if err == nil && !info.IsDir() {
		return "", fmt.Errorf("%w: dataset cache path %q is not a directory", domain.ErrInvalidArgument, dir)
	}
	if err != nil && !errors.Is(err, fs.ErrNotExist) {
		return "", err
	}
	return filepath.Join(dir, hash), nil
}

func datasetMarkerVersion(info fs.FileInfo) readyVersion {
	stat := info.Sys().(*syscall.Stat_t)
	return readyVersion{
		size: info.Size(), mtimeNS: info.ModTime().UnixNano(), ctimeNS: changeTimeNS(stat),
		device: uint64(stat.Dev), inode: uint64(stat.Ino),
	}
}

func (c *DatasetCache) readDatasetGeneration(genPath, name, hash string) (Generation, error) {
	info, err := os.Lstat(genPath)
	if err != nil || !info.IsDir() {
		c.ready.Delete(genPath)
		return Generation{}, err
	}

	markerPath := genPath + ".ready"
	info, err = os.Lstat(markerPath)
	if err != nil || !info.Mode().IsRegular() {
		c.ready.Delete(genPath)
		return Generation{}, err
	}
	version := datasetMarkerVersion(info)
	if cached, ok := c.ready.Load(genPath); ok && cached.(cachedGeneration).version == version {
		return cached.(cachedGeneration).generation, nil
	}
	file, err := os.OpenFile(markerPath, os.O_RDONLY|syscall.O_NOFOLLOW|syscall.O_NONBLOCK, 0)
	if err != nil {
		return Generation{}, err
	}
	defer file.Close()
	info, err = file.Stat()
	if err != nil || !info.Mode().IsRegular() {
		return Generation{}, err
	}
	data, err := io.ReadAll(file)
	if err != nil {
		return Generation{}, err
	}
	var marker datasetReadyMarker
	if json.Unmarshal(data, &marker) != nil || marker.Name != name || marker.ManifestHash != hash {
		return Generation{}, nil
	}
	generation := Generation{Name: name, ManifestHash: hash, Path: genPath, CompletedAt: marker.CompletedAt}
	if version = datasetMarkerVersion(info); version.ctimeNS != 0 {
		c.ready.Store(genPath, cachedGeneration{version: version, generation: generation})
	}
	return generation, nil
}

func (c *DatasetCache) Ready(name, hash string) (string, bool) {
	genPath, err := c.generationPath(name, hash)
	if err != nil {
		return "", false
	}
	generation, _ := c.readDatasetGeneration(genPath, name, hash)
	return generation.Path, generation.Path != ""
}

func (c *DatasetCache) listDatasetGenerations(dir, name string) ([]Generation, error) {
	entries, err := os.ReadDir(dir)
	if errors.Is(err, fs.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var generations []Generation
	for _, entry := range entries {
		hash := entry.Name()
		if !entry.IsDir() || !lowercaseHex(hash, 64) {
			continue
		}
		generation, err := c.readDatasetGeneration(filepath.Join(dir, hash), name, hash)
		if err != nil && !errors.Is(err, fs.ErrNotExist) {
			return nil, err
		}
		if generation.Path != "" {
			generations = append(generations, generation)
		}
	}
	return generations, nil
}

func newestDatasetGeneration(generations []Generation, exceptHash string) Generation {
	var newest Generation
	for _, generation := range generations {
		if generation.ManifestHash == exceptHash {
			continue
		}
		if newest.Path == "" || generation.CompletedAt.After(newest.CompletedAt) ||
			(generation.CompletedAt.Equal(newest.CompletedAt) && generation.ManifestHash > newest.ManifestHash) {
			newest = generation
		}
	}
	return newest
}

func (c *DatasetCache) List() ([]Generation, error) {
	baseDir, err := filepath.Abs(c.baseDir)
	if err != nil {
		return nil, err
	}
	datasets, err := os.ReadDir(baseDir)
	if errors.Is(err, fs.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var generations []Generation
	for _, dataset := range datasets {
		name := dataset.Name()
		if !dataset.IsDir() || !domain.ValidAssetName(name) {
			continue
		}
		items, err := c.listDatasetGenerations(filepath.Join(baseDir, name), name)
		if err != nil {
			return nil, err
		}
		generations = append(generations, items...)
	}
	return generations, nil
}

func (c *DatasetCache) Prepare(name, hash string) (DatasetState, error) {
	state, cleanup, err := c.PrepareDeferred(name, hash)
	if cleanupErr := cleanup(); cleanupErr != nil {
		return DatasetState{}, errors.Join(err, cleanupErr)
	}
	return state, err
}

// PrepareDeferred detaches obsolete trees before making staging available.
// Call cleanup after releasing the dataset reservation lock, even on error.
func (c *DatasetCache) PrepareDeferred(name, hash string) (state DatasetState, cleanup func() error, err error) {
	var deleting []string
	state, err = c.prepare(name, hash, &deleting)
	cleanup = sync.OnceValue(func() error {
		var cleanupErr error
		for _, path := range deleting {
			cleanupErr = errors.Join(cleanupErr, c.finishDatasetDeletion(path, removeGeneratedTree))
		}
		return cleanupErr
	})
	return state, cleanup, err
}

func (c *DatasetCache) prepare(name, hash string, deleting *[]string) (DatasetState, error) {
	genPath, err := c.generationPath(name, hash)
	if err != nil {
		return DatasetState{}, err
	}
	dir := filepath.Dir(genPath)
	stagingPath := filepath.Join(dir, datasetIncomingPrefix+hash)

	c.mu.Lock()
	defer c.mu.Unlock()
	generation, err := c.readDatasetGeneration(genPath, name, hash)
	if err != nil && !errors.Is(err, fs.ErrNotExist) {
		return DatasetState{}, err
	}
	if generation.Path != "" {
		return DatasetState{State: "ready", Path: genPath}, nil
	}
	if stage := c.staging[stagingPath]; stage.verifying {
		return DatasetState{State: "verifying"}, nil
	}

	if err := os.MkdirAll(dir, 0o700); err != nil {
		return DatasetState{}, err
	}
	stageInfo, err := os.Lstat(stagingPath)
	if err != nil && !errors.Is(err, fs.ErrNotExist) {
		return DatasetState{}, err
	}
	if stageInfo != nil && !stageInfo.IsDir() {
		return DatasetState{}, fmt.Errorf("%w: staging path %q is not a directory", domain.ErrConflict, stagingPath)
	}
	if info, err := os.Lstat(genPath); err == nil {
		if !info.IsDir() {
			return DatasetState{}, fmt.Errorf("%w: generation path %q is not a directory", domain.ErrConflict, genPath)
		}
		if stageInfo == nil {
			if err := os.Rename(genPath, stagingPath); err != nil {
				return DatasetState{}, err
			}
		} else {
			path, err := c.detachDatasetTree(genPath, hash)
			if err != nil {
				return DatasetState{}, err
			}
			if path != "" {
				*deleting = append(*deleting, path)
			}
		}
	} else if !errors.Is(err, fs.ErrNotExist) {
		return DatasetState{}, err
	}
	// Keep a failed attempt available to a direct Commit retry. A new transfer
	// must start clean: rsync of a file list will never remove stray entries.
	if failed := c.staging[stagingPath].mismatch; failed != nil && stageInfo != nil && os.SameFile(failed, stageInfo) {
		path, err := c.detachDatasetTree(stagingPath, hash)
		if err != nil {
			return DatasetState{}, err
		}
		if path != "" {
			*deleting = append(*deleting, path)
		}
		delete(c.staging, stagingPath)
	}
	if err := os.MkdirAll(stagingPath, 0o700); err != nil {
		return DatasetState{}, err
	}

	generations, err := c.listDatasetGenerations(dir, name)
	if err != nil {
		return DatasetState{}, err
	}
	linkDest := newestDatasetGeneration(generations, hash).Path
	c.staging[stagingPath] = datasetStaging{linkDest: linkDest}
	return DatasetState{State: "staging", StagingPath: stagingPath, LinkDest: linkDest}, nil
}

// Commit verifies staging synchronously. The Worker runs it in a background job.
func (c *DatasetCache) Commit(ctx context.Context, name, hash string, expect DatasetCommitExpect) (DatasetState, error) {
	genPath, err := c.generationPath(name, hash)
	if err != nil {
		return DatasetState{}, err
	}
	dir := filepath.Dir(genPath)
	stagingPath := filepath.Join(dir, datasetIncomingPrefix+hash)

	c.mu.Lock()
	generation, err := c.readDatasetGeneration(genPath, name, hash)
	if err != nil && !errors.Is(err, fs.ErrNotExist) {
		c.mu.Unlock()
		return DatasetState{}, err
	}
	if generation.Path != "" {
		c.mu.Unlock()
		return DatasetState{State: "ready", Path: genPath}, nil
	}
	stage := c.staging[stagingPath]
	if stage.verifying {
		c.mu.Unlock()
		return DatasetState{State: "verifying"}, nil
	}
	info, err := os.Lstat(stagingPath)
	if errors.Is(err, fs.ErrNotExist) || (err == nil && !info.IsDir()) {
		c.mu.Unlock()
		return DatasetState{}, fmt.Errorf("%w: dataset staging directory %q", domain.ErrNotFound, stagingPath)
	}
	if err != nil {
		c.mu.Unlock()
		return DatasetState{}, err
	}
	stage.verifying = true
	c.staging[stagingPath] = stage
	c.mu.Unlock()

	manifest, digest, mismatch, err := verifyStagedDataset(ctx, stagingPath, hash, expect)

	c.mu.Lock()
	defer c.mu.Unlock()
	stage.verifying = false
	if mismatch != "" {
		stage.mismatch = info
	}
	c.staging[stagingPath] = stage
	if current, statErr := os.Lstat(stagingPath); statErr != nil || !os.SameFile(info, current) {
		return DatasetState{}, fmt.Errorf("%w: staging changed during verification", domain.ErrConflict)
	}
	if err != nil {
		return DatasetState{State: "failed", ErrorKind: "io", Error: err.Error()}, nil
	}
	if mismatch != "" {
		return DatasetState{State: "failed", ErrorKind: "verify_mismatch", Error: mismatch}, nil
	}
	if err := ctx.Err(); err != nil {
		return DatasetState{State: "failed", ErrorKind: "io", Error: err.Error()}, nil
	}

	marker := datasetReadyMarker{
		Name:         name,
		ManifestHash: digest,
		FileCount:    int64(len(manifest.Entries)),
		TotalBytes:   manifest.TotalBytes,
		CompletedAt:  time.Now().UTC(),
		LinkDest:     stage.linkDest,
	}
	// An orphaned marker must not make staging appear ready as soon as it moves.
	if err := os.Remove(genPath + ".ready"); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return DatasetState{State: "failed", ErrorKind: "io", Error: err.Error()}, nil
	}
	c.ready.Delete(genPath)
	if err := os.Rename(stagingPath, genPath); err != nil {
		return DatasetState{State: "failed", ErrorKind: "io", Error: err.Error()}, nil
	}
	if err := writeDatasetJSON(genPath+".ready", marker); err != nil {
		err = errors.Join(err, os.Rename(genPath, stagingPath))
		return DatasetState{State: "failed", ErrorKind: "io", Error: err.Error()}, nil
	}
	delete(c.staging, stagingPath)
	return DatasetState{State: "ready", Path: genPath}, nil
}

func verifyStagedDataset(ctx context.Context, stagingPath, hash string, expect DatasetCommitExpect) (Manifest, string, string, error) {
	if expect.ManifestPath == "" {
		cache, err := OpenHashCache(filepath.Join(filepath.Dir(stagingPath), ".hashcache.json"), HashCacheKeyInode)
		if err != nil {
			return Manifest{}, "", "", err
		}
		manifest, err := BuildManifest(ctx, stagingPath, nil, cache)
		if err != nil {
			return Manifest{}, "", "", err
		}
		if err := cache.Save(); err != nil {
			return Manifest{}, "", "", err
		}
		if manifest.Hash != hash {
			return Manifest{}, "", fmt.Sprintf("manifest hash is %s, expected %s", manifest.Hash, hash), nil
		}
		if expect.FileCount > 0 && int64(len(manifest.Entries)) != expect.FileCount {
			return Manifest{}, "", fmt.Sprintf("file count is %d, expected %d", len(manifest.Entries), expect.FileCount), nil
		}
		return manifest, manifest.Hash, "", nil
	}

	relative, err := localPath(expect.ManifestPath)
	if err != nil || relative != expect.ManifestPath || relative == "." {
		return Manifest{}, "", fmt.Sprintf("manifest path %q is not a clean relative file path", expect.ManifestPath), nil
	}
	root, err := os.OpenRoot(stagingPath)
	if err != nil {
		return Manifest{}, "", "", err
	}
	defer root.Close()
	file, err := root.OpenFile(relative, os.O_RDONLY|syscall.O_NONBLOCK, 0)
	if err != nil {
		return Manifest{}, "", fmt.Sprintf("cannot open manifest inside staging: %v", err), nil
	}
	defer file.Close()
	info, err := file.Stat()
	if err != nil {
		return Manifest{}, "", "", err
	}
	if !info.Mode().IsRegular() {
		return Manifest{}, "", fmt.Sprintf("manifest path %q is not a regular file", relative), nil
	}
	digest, _, err := hashReader(ctx, file)
	if err != nil {
		return Manifest{}, "", "", err
	}
	if digest != hash {
		return Manifest{}, "", fmt.Sprintf("manifest hash is %s, expected %s", digest, hash), nil
	}
	manifest, err := ListDataset(ctx, stagingPath, nil)
	if err != nil {
		return Manifest{}, "", "", err
	}
	if int64(len(manifest.Entries)) != expect.FileCount || manifest.TotalBytes != expect.TotalBytes {
		return Manifest{}, "", fmt.Sprintf("staging has %d files and %d bytes, expected %d files and %d bytes",
			len(manifest.Entries), manifest.TotalBytes, expect.FileCount, expect.TotalBytes), nil
	}
	return manifest, digest, "", nil
}

func (c *DatasetCache) Remove(name, hash string, inUse func(name, hash string) bool) error {
	return c.remove(name, hash, inUse, removeGeneratedTree)
}

func (c *DatasetCache) remove(name, hash string, inUse func(name, hash string) bool, cleanup func(string) error) error {
	paths, err := c.detachDatasetRemoval(name, hash, inUse)
	for _, path := range paths {
		err = errors.Join(err, c.finishDatasetDeletion(path, cleanup))
	}
	return err
}

func (c *DatasetCache) detachDatasetRemoval(name, hash string, inUse func(name, hash string) bool) ([]string, error) {
	genPath, err := c.generationPath(name, hash)
	if err != nil {
		return nil, err
	}
	if inUse != nil && inUse(name, hash) {
		return nil, fmt.Errorf("%w: dataset generation is in use", domain.ErrConflict)
	}
	dir := filepath.Dir(genPath)
	stagingPath := filepath.Join(dir, datasetIncomingPrefix+hash)

	c.mu.Lock()
	defer c.mu.Unlock()
	if c.staging[stagingPath].verifying {
		return nil, fmt.Errorf("%w: dataset generation is being verified", domain.ErrConflict)
	}
	generations, err := c.listDatasetGenerations(dir, name)
	if err != nil {
		return nil, err
	}
	if newestDatasetGeneration(generations, "").ManifestHash == hash {
		return nil, fmt.Errorf("%w: dataset generation is the newest complete generation", domain.ErrConflict)
	}

	_, err = os.Lstat(genPath)
	targetIsStaging := errors.Is(err, fs.ErrNotExist)
	if err != nil && !targetIsStaging {
		return nil, err
	}
	entries, err := os.ReadDir(dir)
	if errors.Is(err, fs.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	for _, entry := range entries {
		if entry.IsDir() && strings.HasPrefix(entry.Name(), datasetIncomingPrefix) &&
			(!targetIsStaging || entry.Name() != filepath.Base(stagingPath)) {
			return nil, fmt.Errorf("%w: dataset has an active staging directory", domain.ErrConflict)
		}
	}

	if err := os.Remove(genPath + ".ready"); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return nil, err
	}
	c.ready.Delete(genPath)
	target := genPath
	if targetIsStaging {
		target = stagingPath
	}
	detached, err := c.detachDatasetTree(target, hash)
	if err != nil {
		return nil, err
	}
	delete(c.staging, stagingPath)

	var paths []string
	if detached != "" {
		paths = append(paths, detached)
	}
	// Also reclaim trees left behind by an interrupted or failed cleanup under this dataset.
	for _, entry := range entries {
		rest, ok := strings.CutPrefix(entry.Name(), datasetDeletingPrefix)
		if !ok {
			continue
		}
		entryHash, suffix, hasSep := strings.Cut(rest, "-")
		if !hasSep || !lowercaseHex(entryHash, 64) || len(suffix) < 26 || strings.IndexFunc(suffix, func(ch rune) bool {
			return !('A' <= ch && ch <= 'Z' || '2' <= ch && ch <= '7')
		}) >= 0 {
			continue
		}
		path := filepath.Join(dir, entry.Name())
		if _, active := c.deleting[path]; !active {
			c.deleting[path] = struct{}{}
			paths = append(paths, path)
		}
	}
	return paths, nil
}

// detachDatasetTree removes a tree from the generation namespace while c.mu is held.
func (c *DatasetCache) detachDatasetTree(path, hash string) (string, error) {
	deleting := filepath.Join(filepath.Dir(path), datasetDeletingPrefix+hash+"-"+rand.Text())
	if err := os.Rename(path, deleting); err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return "", nil
		}
		return "", err
	}
	c.deleting[deleting] = struct{}{}
	return deleting, nil
}

func (c *DatasetCache) finishDatasetDeletion(path string, cleanup func(string) error) error {
	err := cleanup(path)
	c.mu.Lock()
	delete(c.deleting, path)
	c.mu.Unlock()
	return err
}
