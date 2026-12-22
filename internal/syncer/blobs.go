package syncer

import (
	"context"
	"crypto/sha256"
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

const sha256HexLength = 2 * sha256.Size

// blobMode keeps blobs read-only. Run directories hardlink blobs, so workloads share the inode.
const blobMode = 0o444

type BlobCache struct {
	baseDir string
	mu      sync.Mutex
	writers map[string]*blobWriter
}

type blobWriter struct {
	mu    sync.Mutex
	users int
}

func NewBlobCache(baseDir string) *BlobCache {
	return &BlobCache{baseDir: baseDir, writers: make(map[string]*blobWriter)}
}

func (c *BlobCache) Path(sha256Hex string) (string, bool) {
	if !lowercaseHex(sha256Hex, sha256HexLength) {
		return "", false
	}
	return c.blobPath(sha256Hex)
}

func (c *BlobCache) blobPath(sha256Hex string) (string, bool) {
	path := filepath.Join(c.baseDir, sha256Hex)
	info, err := os.Lstat(path)
	if err != nil || !info.Mode().IsRegular() {
		return "", false
	}
	return path, true
}

func (c *BlobCache) List() ([]string, error) {
	entries, err := os.ReadDir(c.baseDir)
	if errors.Is(err, fs.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var hashes []string
	for _, entry := range entries {
		if entry.Type().IsRegular() && lowercaseHex(entry.Name(), sha256HexLength) {
			hashes = append(hashes, entry.Name())
		}
	}
	return hashes, nil
}

func (c *BlobCache) Put(ctx context.Context, expectedSHA256 string, r io.Reader) (string, error) {
	if !lowercaseHex(expectedSHA256, sha256HexLength) {
		return "", fmt.Errorf("%w: invalid blob hash %q", domain.ErrInvalidArgument, expectedSHA256)
	}
	if err := ctx.Err(); err != nil {
		return "", err
	}
	if path, err := c.VerifiedPath(ctx, expectedSHA256); err == nil {
		return path, nil
	} else if !errors.Is(err, domain.ErrNotFound) {
		return "", err
	}
	if r == nil {
		return "", fmt.Errorf("%w: blob %s", domain.ErrNotFound, expectedSHA256)
	}
	_, _, path, err := c.put(ctx, expectedSHA256, r)
	return path, err
}

// VerifiedPath gives the path of a stored blob after it re-hashes the file and restores its read-only mode.
// A blob with other content is unlinked from the cache, so the Hub uploads it again. Existing hardlinks keep their inode.
func (c *BlobCache) VerifiedPath(ctx context.Context, sha256Hex string) (string, error) {
	if !lowercaseHex(sha256Hex, sha256HexLength) {
		return "", fmt.Errorf("%w: invalid blob hash %q", domain.ErrInvalidArgument, sha256Hex)
	}
	path, ok, err := c.verifyBlob(ctx, sha256Hex)
	if err != nil {
		return "", err
	}
	if !ok {
		return "", fmt.Errorf("%w: blob %s", domain.ErrNotFound, sha256Hex)
	}
	return path, nil
}

func (c *BlobCache) verifyBlob(ctx context.Context, hash string) (string, bool, error) {
	path := filepath.Join(c.baseDir, hash)
	file, err := os.OpenFile(path, os.O_RDONLY|syscall.O_NOFOLLOW|syscall.O_NONBLOCK, 0)
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) || errors.Is(err, syscall.ELOOP) {
			return "", false, nil
		}
		if _, ok := c.blobPath(hash); !ok {
			return "", false, nil
		}
		return "", false, err
	}
	defer file.Close()
	info, err := file.Stat()
	if err != nil {
		return "", false, err
	}
	if !info.Mode().IsRegular() {
		return "", false, nil
	}
	got, _, err := hashReader(ctx, file)
	if err != nil {
		return "", false, err
	}
	if got == hash {
		if info.Mode().Perm() != blobMode {
			if err := file.Chmod(blobMode); err != nil {
				return "", false, err
			}
		}
		return path, true, nil
	}
	dir, err := os.Open(c.baseDir)
	if err != nil {
		return "", false, err
	}
	defer dir.Close()
	if err := lockExclusive(dir); err != nil {
		return "", false, err
	}
	// Another writer may have replaced the corrupt entry while this call hashed it.
	if current, err := os.Lstat(path); err == nil && os.SameFile(info, current) {
		if err := os.Remove(path); err != nil && !errors.Is(err, fs.ErrNotExist) {
			return "", false, err
		}
	}
	return "", false, nil
}

func (c *BlobCache) PutFile(ctx context.Context, srcPath string) (sha256Hex string, sizeBytes int64, dstPath string, err error) {
	file, err := openRegular(srcPath)
	if err != nil {
		return "", 0, "", err
	}
	defer file.Close()
	return c.put(ctx, "", file)
}

func (c *BlobCache) put(ctx context.Context, expected string, r io.Reader) (string, int64, string, error) {
	if err := ctx.Err(); err != nil {
		return "", 0, "", err
	}
	if err := os.MkdirAll(c.baseDir, 0o755); err != nil {
		return "", 0, "", err
	}
	staging, err := os.CreateTemp(c.baseDir, ".blob-")
	if err != nil {
		return "", 0, "", err
	}
	defer os.Remove(staging.Name())
	digest := sha256.New()
	size, copyErr := copyContext(ctx, io.MultiWriter(staging, digest), r)
	if copyErr != nil {
		staging.Close()
		return "", size, "", copyErr
	}
	hash := fmt.Sprintf("%x", digest.Sum(nil))
	if expected != "" && hash != expected {
		staging.Close()
		return "", size, "", fmt.Errorf("%w: blob SHA-256 mismatch: expected %s, got %s", domain.ErrInvalidArgument, expected, hash)
	}
	chmodErr := staging.Chmod(blobMode)
	if err := errors.Join(chmodErr, staging.Close()); err != nil {
		return "", size, "", err
	}

	c.mu.Lock()
	writer := c.writers[hash]
	if writer == nil {
		writer = &blobWriter{}
		c.writers[hash] = writer
	}
	writer.users++
	c.mu.Unlock()
	writer.mu.Lock()
	defer func() {
		writer.mu.Unlock()
		c.mu.Lock()
		writer.users--
		if writer.users == 0 {
			delete(c.writers, hash)
		}
		c.mu.Unlock()
	}()

	path := filepath.Join(c.baseDir, hash)
	for {
		if err := ctx.Err(); err != nil {
			return "", size, "", err
		}
		if existing, ok, err := c.verifyBlob(ctx, hash); err != nil {
			return "", size, "", err
		} else if ok {
			return hash, size, existing, nil
		}
		published, err := c.publishBlob(ctx, staging.Name(), path)
		if err != nil {
			return "", size, "", err
		}
		if published {
			return hash, size, path, nil
		}
		// Another cache instance published this hash while we were verifying.
	}
}

func (c *BlobCache) publishBlob(ctx context.Context, staging, path string) (bool, error) {
	dir, err := os.Open(c.baseDir)
	if err != nil {
		return false, err
	}
	defer dir.Close()
	if err := lockExclusive(dir); err != nil {
		return false, err
	}
	if err := ctx.Err(); err != nil {
		return false, err
	}
	info, err := os.Lstat(path)
	if err == nil && info.Mode().IsRegular() {
		return false, nil
	}
	if err != nil && !errors.Is(err, fs.ErrNotExist) {
		return false, err
	}
	err = os.Rename(staging, path)
	return err == nil, err
}

func HashFile(path string) (sha256Hex string, sizeBytes int64, err error) {
	return hashFile(context.Background(), path)
}

func hashFile(ctx context.Context, path string) (string, int64, error) {
	file, err := openRegular(path)
	if err != nil {
		return "", 0, err
	}
	defer file.Close()
	return hashReader(ctx, file)
}

type WeightRef struct {
	Name   string
	SHA256 string
}

func (c *BlobCache) PrepareWeightsDir(ctx context.Context, weights []WeightRef, destDir string) error {
	return stageDirectory(ctx, destDir, func(root *os.Root) error {
		names := make([]string, len(weights))
		for i, weight := range weights {
			if err := ctx.Err(); err != nil {
				return err
			}
			name, err := localPath(weight.Name)
			if err != nil {
				return err
			}
			if name == "." || !lowercaseHex(weight.SHA256, sha256HexLength) {
				return fmt.Errorf("%w: invalid weight reference %q (%q)", domain.ErrInvalidArgument, weight.Name, weight.SHA256)
			}
			if err := root.MkdirAll(filepath.Dir(name), 0o755); err != nil {
				return err
			}
			names[i] = name
		}
		failures := make([]error, len(weights))
		parallelFor(ctx, len(weights), 8, func(i int) {
			failures[i] = c.prepareWeight(ctx, root, names[i], weights[i])
		})
		for _, err := range failures {
			if err != nil {
				return err
			}
		}
		return ctx.Err()
	})
}

func (c *BlobCache) prepareWeight(ctx context.Context, root *os.Root, name string, weight WeightRef) error {
	source, err := c.VerifiedPath(ctx, weight.SHA256)
	if errors.Is(err, domain.ErrNotFound) {
		return fmt.Errorf("%w: weight %q blob %s", domain.ErrNotFound, weight.Name, weight.SHA256)
	}
	if err != nil {
		return err
	}
	// The destination is private staging with no symlinks. A hardlink shares the read-only blob inode.
	if err := os.Link(source, filepath.Join(root.Name(), name)); err == nil || errors.Is(err, fs.ErrExist) {
		return err
	}
	file, err := os.OpenFile(source, os.O_RDONLY|syscall.O_NOFOLLOW|syscall.O_NONBLOCK, 0)
	if err != nil {
		return err
	}
	defer file.Close()
	info, err := file.Stat()
	if err != nil {
		return err
	}
	if !info.Mode().IsRegular() {
		return fmt.Errorf("%w: %q is not a regular file", domain.ErrInvalidArgument, source)
	}
	return writeRegular(ctx, root, name, file, blobMode)
}
