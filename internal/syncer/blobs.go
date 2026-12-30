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
	busy  chan struct{}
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
	blob, err := c.Verify(ctx, sha256Hex)
	return blob.Path, err
}

// VerifiedBlob records the identity of the descriptor that supplied the hashed bytes.
type VerifiedBlob struct {
	Path string
	Info os.FileInfo
}

// Verify also returns the file identity for callers that reuse a completed check.
func (c *BlobCache) Verify(ctx context.Context, sha256Hex string) (VerifiedBlob, error) {
	if !lowercaseHex(sha256Hex, sha256HexLength) {
		return VerifiedBlob{}, fmt.Errorf("%w: invalid blob hash %q", domain.ErrInvalidArgument, sha256Hex)
	}
	blob, ok, err := c.verifyBlob(ctx, sha256Hex)
	if err != nil {
		return VerifiedBlob{}, err
	}
	if !ok {
		return VerifiedBlob{}, fmt.Errorf("%w: blob %s", domain.ErrNotFound, sha256Hex)
	}
	return blob, nil
}

func (c *BlobCache) verifyBlob(ctx context.Context, hash string) (VerifiedBlob, bool, error) {
	file, info, err := c.openBlob(hash)
	if err != nil {
		return VerifiedBlob{}, false, err
	}
	if file == nil {
		return VerifiedBlob{}, false, nil
	}
	defer file.Close()
	got, _, err := hashReader(ctx, file)
	if err != nil {
		return VerifiedBlob{}, false, err
	}
	if got == hash && info.Mode().Perm() != blobMode {
		if err := file.Chmod(blobMode); err != nil {
			return VerifiedBlob{}, false, err
		}
	}
	if got == hash {
		after, err := file.Stat()
		if err != nil {
			return VerifiedBlob{}, false, err
		}
		if !os.SameFile(info, after) || info.Size() != after.Size() || !info.ModTime().Equal(after.ModTime()) {
			return VerifiedBlob{}, false, fmt.Errorf("%w: blob %s changed during verification", domain.ErrPrecondition, hash)
		}
		return VerifiedBlob{Path: file.Name(), Info: after}, true, nil
	}
	return VerifiedBlob{}, false, c.removeCorrupt(ctx, file.Name(), info)
}

// A nil file with no error denotes a missing or non-regular cache entry.
func (c *BlobCache) openBlob(hash string) (*os.File, os.FileInfo, error) {
	path := filepath.Join(c.baseDir, hash)
	file, err := os.OpenFile(path, os.O_RDONLY|syscall.O_NOFOLLOW|syscall.O_NONBLOCK, 0)
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) || errors.Is(err, syscall.ELOOP) {
			return nil, nil, nil
		}
		if _, ok := c.blobPath(hash); !ok {
			return nil, nil, nil
		}
		return nil, nil, err
	}
	info, err := file.Stat()
	if err != nil || !info.Mode().IsRegular() {
		file.Close()
		return nil, nil, err
	}
	return file, info, nil
}

func (c *BlobCache) removeCorrupt(ctx context.Context, path string, info os.FileInfo) error {
	dir, err := os.Open(c.baseDir)
	if err != nil {
		return err
	}
	defer dir.Close()
	if err := lockExclusiveContext(ctx, dir); err != nil {
		return err
	}
	// Another writer may have replaced the corrupt entry while this call hashed it.
	if current, err := os.Lstat(path); err == nil && os.SameFile(info, current) {
		if err := os.Remove(path); err != nil && !errors.Is(err, fs.ErrNotExist) {
			return err
		}
	}
	return nil
}

// MaterializeVerified publishes a private, read-only file named hash in dstDir.
// reserve admits the source descriptor's byte count before any staging I/O.
// The caller owns the directory and releases the reservation on failure or removal.
func (c *BlobCache) MaterializeVerified(ctx context.Context, hash, dstDir string, reserve func(int64) error) (VerifiedBlob, error) {
	if !lowercaseHex(hash, sha256HexLength) {
		return VerifiedBlob{}, fmt.Errorf("%w: invalid blob hash %q", domain.ErrInvalidArgument, hash)
	}
	if err := ctx.Err(); err != nil {
		return VerifiedBlob{}, err
	}
	src, info, err := c.openBlob(hash)
	if err != nil {
		return VerifiedBlob{}, err
	}
	if src == nil {
		return VerifiedBlob{}, fmt.Errorf("%w: blob %s", domain.ErrNotFound, hash)
	}
	defer src.Close()
	if err := reserve(info.Size()); err != nil {
		return VerifiedBlob{}, err
	}

	// clonefile requires a non-existent destination. A unique subdirectory
	// also keeps a failed clone or partial copy out of the published namespace.
	tmp, err := os.MkdirTemp(dstDir, ".materialize-")
	if err != nil {
		return VerifiedBlob{}, err
	}
	defer os.RemoveAll(tmp)
	dir, err := os.Open(tmp)
	if err != nil {
		return VerifiedBlob{}, err
	}
	defer dir.Close()
	cloned, err := tryCloneFile(src, dir, hash)
	if err != nil {
		return VerifiedBlob{}, err
	}
	flags := os.O_RDONLY
	if !cloned {
		flags = os.O_WRONLY | os.O_CREATE | os.O_EXCL
	}
	dst, err := os.OpenFile(filepath.Join(tmp, hash), flags|syscall.O_NOFOLLOW|syscall.O_NONBLOCK, 0600)
	if err != nil {
		return VerifiedBlob{}, err
	}
	got, after, err := verifyPrivate(ctx, src, dst, info.Size(), cloned)
	if err = errors.Join(err, dst.Close()); err != nil {
		return VerifiedBlob{}, err
	}
	if got != hash {
		if err := c.removeCorrupt(ctx, src.Name(), info); err != nil {
			return VerifiedBlob{}, err
		}
		return VerifiedBlob{}, fmt.Errorf("%w: blob %s", domain.ErrNotFound, hash)
	}
	if err := ctx.Err(); err != nil {
		return VerifiedBlob{}, err
	}
	if !cloned {
		current, err := src.Stat()
		if err != nil {
			return VerifiedBlob{}, err
		}
		if !os.SameFile(info, current) || info.Size() != current.Size() || !info.ModTime().Equal(current.ModTime()) {
			return VerifiedBlob{}, fmt.Errorf("%w: weight changed during copy", domain.ErrPrecondition)
		}
	}
	if after.Size() != info.Size() {
		return VerifiedBlob{}, fmt.Errorf("%w: weight size changed during verification", domain.ErrPrecondition)
	}
	path := filepath.Join(dstDir, hash)
	if err := os.Rename(dst.Name(), path); err != nil {
		return VerifiedBlob{}, err
	}
	return VerifiedBlob{Path: path, Info: after}, nil
}

func verifyPrivate(ctx context.Context, src, dst *os.File, size int64, cloned bool) (string, os.FileInfo, error) {
	var digest string
	before, err := dst.Stat()
	if err != nil {
		return "", nil, err
	}
	if cloned {
		if before.Size() > size {
			return "", nil, fmt.Errorf("%w: cloned weight exceeds reservation", domain.ErrPrecondition)
		}
		digest, _, err = hashReader(ctx, dst)
	} else {
		// A growing source must never write past the reservation.
		h := sha256.New()
		_, err = copyContext(ctx, dst, io.TeeReader(io.LimitReader(src, size), h))
		digest = fmt.Sprintf("%x", h.Sum(nil))
	}
	if err != nil {
		return "", nil, err
	}
	if err := dst.Chmod(blobMode); err != nil {
		return "", nil, err
	}
	after, err := dst.Stat()
	if err != nil {
		return "", nil, err
	}
	if !os.SameFile(before, after) || !after.Mode().IsRegular() || after.Mode().Perm() != blobMode ||
		(cloned && (before.Size() != after.Size() || !before.ModTime().Equal(after.ModTime()))) {
		return "", nil, fmt.Errorf("%w: private weight changed during verification", domain.ErrPrecondition)
	}
	return digest, after, nil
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
		writer = &blobWriter{busy: make(chan struct{}, 1)}
		c.writers[hash] = writer
	}
	writer.users++
	c.mu.Unlock()
	defer func() {
		c.mu.Lock()
		writer.users--
		if writer.users == 0 {
			delete(c.writers, hash)
		}
		c.mu.Unlock()
	}()

	// A publisher can itself be waiting for the directory lock.
	select {
	case writer.busy <- struct{}{}:
		defer func() { <-writer.busy }()
	case <-ctx.Done():
		return "", size, "", ctx.Err()
	}

	path := filepath.Join(c.baseDir, hash)
	for {
		if err := ctx.Err(); err != nil {
			return "", size, "", err
		}
		if existing, ok, err := c.verifyBlob(ctx, hash); err != nil {
			return "", size, "", err
		} else if ok {
			return hash, size, existing.Path, nil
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
	if err := lockExclusiveContext(ctx, dir); err != nil {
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
	return HashFileContext(context.Background(), path)
}

// HashFileContext returns the SHA-256 and byte count of a regular file.
// Cancellation between reads returns the count so far and no digest.
func HashFileContext(ctx context.Context, path string) (string, int64, error) {
	if err := ctx.Err(); err != nil {
		return "", 0, err
	}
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
	return PrepareWeightsDirWith(ctx, weights, destDir, c.Verify)
}

// PrepareWeightsDirWith resolves unique digests in declaration order. A later
// verification can span RPCs, so do not create staging or links until all pass.
func PrepareWeightsDirWith(ctx context.Context, weights []WeightRef, destDir string, verify func(context.Context, string) (VerifiedBlob, error)) error {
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
		names[i] = name
	}
	verified := make(map[string]VerifiedBlob)
	for _, weight := range weights {
		if _, ok := verified[weight.SHA256]; ok {
			continue
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		blob, err := verify(ctx, weight.SHA256)
		if errors.Is(err, domain.ErrNotFound) {
			return fmt.Errorf("weight %q blob %s: %w", weight.Name, weight.SHA256, err)
		}
		if err != nil {
			return err
		}
		verified[weight.SHA256] = blob
	}
	return stageDirectory(ctx, destDir, func(root *os.Root) error {
		for i, weight := range weights {
			if err := ctx.Err(); err != nil {
				return err
			}
			if err := root.MkdirAll(filepath.Dir(names[i]), 0755); err != nil {
				return err
			}
			if err := prepareWeight(ctx, root, names[i], weight, verified[weight.SHA256]); err != nil {
				return err
			}
		}
		return nil
	})
}

func (blob VerifiedBlob) matches(current os.FileInfo) bool {
	return current.Mode().IsRegular() && current.Mode().Perm() == blobMode &&
		os.SameFile(blob.Info, current) && current.Size() == blob.Info.Size() &&
		current.ModTime().Equal(blob.Info.ModTime())
}

func prepareWeight(ctx context.Context, root *os.Root, name string, weight WeightRef, blob VerifiedBlob) error {
	source := blob.Path
	current, err := os.Lstat(source)
	if err != nil {
		return err
	}
	if !blob.matches(current) {
		return fmt.Errorf("%w: weight %q changed before linking", domain.ErrPrecondition, weight.Name)
	}
	if err := os.Link(source, filepath.Join(root.Name(), name)); err == nil {
		linked, err := root.Lstat(name)
		if err != nil {
			return err
		}
		if !blob.matches(linked) {
			return fmt.Errorf("%w: weight %q changed while linking", domain.ErrPrecondition, weight.Name)
		}
		return nil
	} else if errors.Is(err, fs.ErrExist) {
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
	// The staging directory is private until stageDirectory publishes it.
	digest := sha256.New()
	if err := writeRegular(ctx, root, name, io.TeeReader(file, digest), blobMode); err != nil {
		return err
	}
	if fmt.Sprintf("%x", digest.Sum(nil)) != weight.SHA256 {
		return errors.Join(fmt.Errorf("%w: weight %q copy digest mismatch", domain.ErrPrecondition, weight.Name), root.Remove(name))
	}
	return nil
}

// LinkRefBlob requires an actual hard link for an upstream reference.
func LinkRefBlob(source, dest string) error {
	if err := os.Link(source, dest); err != nil {
		return fmt.Errorf("hardlink upstream reference (keep blob cache and run directory on the same filesystem and check link permissions): %w", err)
	}
	return nil
}
