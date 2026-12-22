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
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/ennes323/perilea/internal/domain"
)

func lowercaseHex(value string, length int) bool {
	if len(value) != length {
		return false
	}
	for _, ch := range value {
		if !('0' <= ch && ch <= '9' || 'a' <= ch && ch <= 'f') {
			return false
		}
	}
	return true
}

func localPath(name string) (string, error) {
	if !filepath.IsLocal(name) || strings.ContainsRune(name, 0) {
		return "", fmt.Errorf("%w: unsafe relative path %q", domain.ErrInvalidArgument, name)
	}
	for part := range strings.SplitSeq(name, string(filepath.Separator)) {
		if part == ".." {
			return "", fmt.Errorf("%w: unsafe relative path %q", domain.ErrInvalidArgument, name)
		}
	}
	return filepath.Clean(name), nil
}

type contextReader struct {
	ctx context.Context
	io.Reader
}

func (r contextReader) Read(p []byte) (int, error) {
	if err := r.ctx.Err(); err != nil {
		return 0, err
	}
	return r.Reader.Read(p)
}

var copyBuffers = sync.Pool{New: func() any { return new([512 << 10]byte) }}

func copyContext(ctx context.Context, dst io.Writer, src io.Reader) (int64, error) {
	buffer := copyBuffers.Get().(*[512 << 10]byte)
	defer copyBuffers.Put(buffer)
	// Hide ReaderFrom and WriterTo so every read checks cancellation and uses the pooled buffer.
	return io.CopyBuffer(struct{ io.Writer }{dst}, contextReader{ctx, src}, buffer[:])
}

func parallelFor(ctx context.Context, count, limit int, fn func(int)) {
	workers := min(count, limit, runtime.GOMAXPROCS(0))
	if workers <= 1 {
		for i := 0; i < count && ctx.Err() == nil; i++ {
			fn(i)
		}
		return
	}
	var next atomic.Int64
	var group sync.WaitGroup
	work := func() {
		for ctx.Err() == nil {
			i := int(next.Add(1) - 1)
			if i >= count {
				return
			}
			fn(i)
		}
	}
	for range workers - 1 {
		group.Go(work)
	}
	work()
	group.Wait()
}

func hashReader(ctx context.Context, r io.Reader) (string, int64, error) {
	digest := sha256.New()
	size, err := copyContext(ctx, digest, r)
	if err != nil {
		return "", size, err
	}
	return fmt.Sprintf("%x", digest.Sum(nil)), size, nil
}

// O_NONBLOCK keeps opening a special file from waiting for a second process.
func openRegular(path string) (*os.File, error) {
	file, err := os.OpenFile(path, os.O_RDONLY|syscall.O_NONBLOCK, 0)
	if err != nil {
		return nil, err
	}
	info, err := file.Stat()
	if err != nil {
		file.Close()
		return nil, err
	}
	if !info.Mode().IsRegular() {
		file.Close()
		return nil, fmt.Errorf("%w: %q is not a regular file", domain.ErrInvalidArgument, path)
	}
	return file, nil
}

func writeRegular(ctx context.Context, root *os.Root, name string, r io.Reader, mode os.FileMode) error {
	file, err := root.OpenFile(name, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return err
	}
	_, err = copyContext(ctx, file, r)
	if err == nil {
		err = file.Chmod(mode.Perm())
	}
	closeErr := file.Close()
	if err != nil {
		return err
	}
	return closeErr
}

func stageDirectory(ctx context.Context, destDir string, fill func(*os.Root) error) (err error) {
	destDir = filepath.Clean(destDir)
	parent := filepath.Dir(destDir)
	if err := os.MkdirAll(parent, 0o755); err != nil {
		return err
	}
	staging, err := os.MkdirTemp(parent, ".perilea-stage-")
	if err != nil {
		return err
	}
	defer func() {
		if err != nil {
			err = errors.Join(err, removeGeneratedTree(staging))
		}
	}()

	root, err := os.OpenRoot(staging)
	if err != nil {
		return err
	}
	defer root.Close()
	if err := fill(root); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	// An empty work directory may have been pre-created by the run setup.
	if err := syscall.Rename(staging, destDir); err != nil {
		return &os.LinkError{Op: "rename", Old: staging, New: destDir, Err: err}
	}
	return nil
}

func removeGeneratedTree(path string) error {
	err := os.RemoveAll(path)
	if !errors.Is(err, fs.ErrPermission) {
		return err
	}
	// Preserved archive modes can leave an unpublished directory read-only.
	err = filepath.WalkDir(path, func(name string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if entry.IsDir() {
			return os.Chmod(name, 0o700)
		}
		return nil
	})
	if err != nil {
		return err
	}
	return os.RemoveAll(path)
}

func lockExclusiveContext(ctx context.Context, lock *os.File) error {
	retry := time.NewTicker(50 * time.Millisecond)
	defer retry.Stop()
	for {
		err := syscall.Flock(int(lock.Fd()), syscall.LOCK_EX|syscall.LOCK_NB)
		switch err {
		case syscall.EINTR:
			continue
		case syscall.EWOULDBLOCK:
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-retry.C:
			}
		default:
			return err
		}
	}
}

func lockExclusive(file *os.File) error {
	for {
		err := syscall.Flock(int(file.Fd()), syscall.LOCK_EX)
		if err != syscall.EINTR {
			return err
		}
	}
}
