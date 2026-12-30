package syncer

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"

	"github.com/ennes323/perilea/internal/domain"
)

type BindResult struct {
	Name         string
	Path         string
	ManifestHash string
	ExpectedHash string
	DriftWarning string
}

func BindLocalDataset(ctx context.Context, spec domain.DatasetSpec) (BindResult, error) {
	result, _, err := bindDataset(ctx, spec, nil, false)
	return result, err
}

// BindDatasetWithCache opens and saves the Hub path cache only for computed
// manifests. A supplied manifest needs only its digest and the transfer list.
func BindDatasetWithCache(ctx context.Context, spec domain.DatasetSpec, cachePath string) (BindResult, Manifest, error) {
	if spec.ManifestPath != "" {
		return BindDataset(ctx, spec, nil)
	}
	cache, err := OpenHashCache(cachePath, HashCacheKeyPath)
	if err != nil {
		return BindResult{}, Manifest{}, err
	}
	result, manifest, err := BindDataset(ctx, spec, cache)
	if err == nil {
		err = cache.Save()
	}
	return result, manifest, err
}

func BindDataset(ctx context.Context, spec domain.DatasetSpec, cache *HashCache) (BindResult, Manifest, error) {
	return bindDataset(ctx, spec, cache, true)
}

func bindDataset(ctx context.Context, spec domain.DatasetSpec, cache *HashCache, includeEntries bool) (BindResult, Manifest, error) {
	if spec.Name == "" || spec.Path == "" {
		return BindResult{}, Manifest{}, fmt.Errorf("%w: dataset name and path are required", domain.ErrInvalidArgument)
	}
	if err := ctx.Err(); err != nil {
		return BindResult{}, Manifest{}, err
	}
	info, err := os.Stat(spec.Path)
	if errors.Is(err, fs.ErrNotExist) {
		return BindResult{}, Manifest{}, fmt.Errorf("%w: dataset directory %q", domain.ErrNotFound, spec.Path)
	}
	if err != nil {
		return BindResult{}, Manifest{}, err
	}
	if !info.IsDir() {
		return BindResult{}, Manifest{}, fmt.Errorf("%w: dataset path %q is not a directory", domain.ErrInvalidArgument, spec.Path)
	}

	var digest string
	var manifest Manifest
	if spec.ManifestPath != "" {
		path := spec.ManifestPath
		if !filepath.IsAbs(path) {
			path = filepath.Join(spec.Path, path)
		}
		digest, _, err = HashFileContext(ctx, path)
		if errors.Is(err, fs.ErrNotExist) {
			return BindResult{}, Manifest{}, fmt.Errorf("%w: dataset manifest %q", domain.ErrNotFound, path)
		}
		if err == nil && includeEntries {
			manifest, err = ListDataset(ctx, spec.Path, spec.Exclude)
		}
	} else if includeEntries {
		manifest, err = BuildManifest(ctx, spec.Path, spec.Exclude, cache)
		digest = manifest.Hash
	} else {
		digest, err = hashDataset(ctx, spec.Path, spec.Exclude)
	}
	if err != nil {
		return BindResult{}, Manifest{}, fmt.Errorf("dataset %q manifest: %w", spec.Name, err)
	}
	result := BindResult{
		Name:         spec.Name,
		Path:         spec.Path,
		ManifestHash: digest,
		ExpectedHash: spec.ManifestHash,
	}
	if result.ExpectedHash != "" && result.ExpectedHash != result.ManifestHash {
		result.DriftWarning = fmt.Sprintf("dataset %q manifest drift: expected %s, got %s", result.Name, result.ExpectedHash, result.ManifestHash)
	}
	return result, manifest, nil
}

func hashDataset(ctx context.Context, path string, excludes []string) (string, error) {
	manifest, err := BuildManifest(ctx, path, excludes, nil)
	return manifest.Hash, err
}
