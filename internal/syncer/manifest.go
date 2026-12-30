package syncer

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"log"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"syscall"

	"github.com/ennes323/perilea/internal/domain"
)

type ManifestEntry struct {
	RelPath    string `json:"rel_path"`
	Size       int64  `json:"size"`
	SHA256     string `json:"sha256"`
	Symlink    bool   `json:"symlink,omitempty"`
	LinkTarget string `json:"-"`
}

type Manifest struct {
	Hash       string
	Entries    []ManifestEntry
	TotalBytes int64
}

type HashCacheKeyMode int

const (
	HashCacheKeyPath HashCacheKeyMode = iota
	HashCacheKeyInode
)

type cachedFileHash struct {
	Size    int64  `json:"size"`
	MtimeNS int64  `json:"mtime_ns"`
	SHA256  string `json:"sha256"`
}

type HashCache struct {
	path    string
	mode    HashCacheKeyMode
	mu      sync.RWMutex
	entries map[string]cachedFileHash
	dirty   bool
}

func OpenHashCache(path string, mode HashCacheKeyMode) (*HashCache, error) {
	if mode != HashCacheKeyPath && mode != HashCacheKeyInode {
		return nil, fmt.Errorf("%w: invalid hash cache mode %d", domain.ErrInvalidArgument, mode)
	}
	cache := &HashCache{path: path, mode: mode, entries: make(map[string]cachedFileHash)}
	data, err := os.ReadFile(path)
	if errors.Is(err, fs.ErrNotExist) {
		return cache, nil
	}
	if err != nil {
		return nil, err
	}
	err = json.Unmarshal(data, &cache.entries)
	if err == nil {
		if cache.entries == nil {
			err = errors.New("expected a hash map")
		}
		for key, entry := range cache.entries {
			if key == "" || entry.Size < 0 || !lowercaseHex(entry.SHA256, sha256HexLength) {
				err = errors.New("invalid file hash entry")
				break
			}
		}
	}
	if err != nil {
		// A type error can leave a partially populated map. Trust none of it.
		log.Printf("warning: rebuilding corrupt hash cache %q: %v", path, err)
		cache.entries = make(map[string]cachedFileHash)
		cache.dirty = true
	}
	return cache, nil
}

func (c *HashCache) Save() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if !c.dirty {
		return nil
	}
	if err := os.MkdirAll(filepath.Dir(c.path), 0o700); err != nil {
		return err
	}
	if err := writeDatasetJSON(c.path, c.entries); err != nil {
		return err
	}
	c.dirty = false
	return nil
}

func writeDatasetJSON(path string, value any) error {
	file, err := os.CreateTemp(filepath.Dir(path), ".dataset-*")
	if err != nil {
		return err
	}
	defer os.Remove(file.Name())
	writeErr := json.NewEncoder(file).Encode(value)
	closeErr := file.Close()
	if writeErr != nil || closeErr != nil {
		return errors.Join(writeErr, closeErr)
	}
	return os.Rename(file.Name(), path)
}

func (c *HashCache) hashFile(ctx context.Context, name, relative string, info fs.FileInfo) (string, int64, error) {
	key := relative
	if c.mode == HashCacheKeyInode {
		stat := info.Sys().(*syscall.Stat_t)
		key = fmt.Sprintf("%d:%d", uint64(stat.Dev), uint64(stat.Ino))
	}
	size, mtime := info.Size(), info.ModTime().UnixNano()
	c.mu.RLock()
	cached := c.entries[key]
	c.mu.RUnlock()
	if cached.Size == size && cached.MtimeNS == mtime && lowercaseHex(cached.SHA256, 64) {
		return cached.SHA256, size, nil
	}
	digest, actualSize, err := HashFileContext(ctx, name)
	if err == nil && size == actualSize {
		c.mu.Lock()
		value := cachedFileHash{Size: size, MtimeNS: mtime, SHA256: digest}
		if c.entries[key] != value {
			c.entries[key] = value
			c.dirty = true
		}
		c.mu.Unlock()
	}
	return digest, actualSize, err
}

func BuildManifest(ctx context.Context, root string, excludes []string, cache *HashCache) (Manifest, error) {
	manifest, err := walkDataset(ctx, root, excludes, cache, true)
	if err != nil {
		return Manifest{}, err
	}
	digest := sha256.New()
	for _, entry := range manifest.Entries {
		// Regular-file lines keep the original encoding, so datasets without
		// symlinks keep their hashes. A link line cannot equal a file line.
		format := "%q\t%d\t%s\n"
		if entry.Symlink {
			format = "%q\t%d\tsymlink:%s\n"
		}
		fmt.Fprintf(digest, format, entry.RelPath, entry.Size, entry.SHA256)
	}
	manifest.Hash = fmt.Sprintf("%x", digest.Sum(nil))
	return manifest, nil
}

// ListDataset returns the transfer set and byte count without hashing file contents.
func ListDataset(ctx context.Context, root string, excludes []string) (Manifest, error) {
	return walkDataset(ctx, root, excludes, nil, false)
}

func walkDataset(ctx context.Context, root string, excludes []string, cache *HashCache, hashContents bool) (Manifest, error) {
	for _, pattern := range excludes {
		if !strings.HasSuffix(pattern, "/") {
			if _, err := filepath.Match(pattern, ""); err != nil {
				return Manifest{}, fmt.Errorf("%w: invalid dataset exclude %q: %w", domain.ErrInvalidArgument, pattern, err)
			}
		}
	}

	// The dataset root may be a mount alias. WalkDir does not follow links below it.
	walkRoot, err := filepath.EvalSymlinks(root)
	if err != nil {
		return Manifest{}, err
	}
	var manifest Manifest
	type hashJob struct {
		name  string
		entry fs.DirEntry
		index int
		err   error
	}
	var jobs []hashJob
	err = filepath.WalkDir(walkRoot, func(name string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		if name == walkRoot {
			return nil
		}
		relative, err := filepath.Rel(walkRoot, name)
		if err != nil {
			return err
		}
		relPath := filepath.ToSlash(relative)
		for _, pattern := range excludes {
			if strings.HasSuffix(pattern, "/") {
				if entry.IsDir() && relPath+"/" == pattern {
					return filepath.SkipDir
				}
				continue
			}
			matchPath, _ := filepath.Match(pattern, relative)
			matchName, _ := filepath.Match(pattern, entry.Name())
			if matchPath || matchName {
				if entry.IsDir() {
					return filepath.SkipDir
				}
				return nil
			}
		}

		item := ManifestEntry{RelPath: relPath}
		switch {
		case entry.Type()&os.ModeSymlink != 0:
			target, err := os.Readlink(name)
			if err != nil {
				return err
			}
			item.Symlink = true
			item.LinkTarget = target
			item.Size = int64(len(target))
			if hashContents {
				item.SHA256 = fmt.Sprintf("%x", sha256.Sum256([]byte(target)))
			}
		case entry.Type().IsRegular():
			if hashContents {
				jobs = append(jobs, hashJob{name: name, entry: entry, index: len(manifest.Entries)})
			} else {
				info, err := entry.Info()
				if err != nil {
					return err
				}
				item.Size = info.Size()
			}
		default:
			return nil
		}
		manifest.Entries = append(manifest.Entries, item)
		return nil
	})
	if err != nil {
		return Manifest{}, err
	}
	parallelFor(ctx, len(jobs), 8, func(i int) {
		job := &jobs[i]
		item := &manifest.Entries[job.index]
		if cache == nil {
			item.SHA256, item.Size, job.err = HashFileContext(ctx, job.name)
			return
		}
		info, err := job.entry.Info()
		if err != nil {
			job.err = err
			return
		}
		item.SHA256, item.Size, job.err = cache.hashFile(ctx, job.name, item.RelPath, info)
	})
	if err := ctx.Err(); err != nil {
		return Manifest{}, err
	}
	for _, job := range jobs {
		if job.err != nil {
			return Manifest{}, job.err
		}
	}
	for _, item := range manifest.Entries {
		manifest.TotalBytes += item.Size
	}
	slices.SortFunc(manifest.Entries, func(a, b ManifestEntry) int {
		return strings.Compare(a.RelPath, b.RelPath)
	})
	return manifest, nil
}
