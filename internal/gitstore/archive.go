package gitstore

import (
	"archive/tar"
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/ennes323/perilea/internal/domain"
)

const (
	tarIOBufSize   = 256 * 1024
	tarCopyBufSize = 64 * 1024
)

var (
	tarReaderPool = sync.Pool{
		New: func() any { return bufio.NewReaderSize(nil, tarIOBufSize) },
	}
	tarWriterPool = sync.Pool{
		New: func() any { return bufio.NewWriterSize(nil, tarIOBufSize) },
	}
	tarCopyBufPool = sync.Pool{
		New: func() any {
			buf := make([]byte, tarCopyBufSize)
			return &buf
		},
	}
)

// tarTrailerReader wraps a buffered reader and detects when tar.Reader hits
// raw EOF at an entry boundary without observing a tar end-of-archive zero block.
type tarTrailerReader struct {
	r      *bufio.Reader
	hitEOF bool
}

func (t *tarTrailerReader) Read(p []byte) (int, error) {
	n, err := t.r.Read(p)
	if errors.Is(err, io.EOF) {
		t.hitEOF = true
	}
	return n, err
}

func (s *Store) ExportTreeTar(ctx context.Context, treeOrRef string, w io.Writer) error {
	tree, err := resolve(s.command(ctx), treeOrRef, "tree")
	if err != nil {
		return err
	}
	// Normalize timestamps in Go rather than passing git archive --mtime (Git >= 2.45 only),
	// so deterministic tree archives work on older Linux distributions (e.g., Debian 12 Git 2.39).
	cmd := s.command(ctx, "-c", "tar.umask=0022", "archive", "--format=tar", tree)
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return err
	}
	if err := cmd.Start(); err != nil {
		return err
	}

	br := tarReaderPool.Get().(*bufio.Reader)
	br.Reset(stdout)
	defer func() {
		br.Reset(nil)
		tarReaderPool.Put(br)
	}()

	bw := tarWriterPool.Get().(*bufio.Writer)
	bw.Reset(w)
	defer func() {
		bw.Reset(nil)
		tarWriterPool.Put(bw)
	}()

	copyBufPtr := tarCopyBufPool.Get().(*[]byte)
	defer tarCopyBufPool.Put(copyBufPtr)
	copyBuf := *copyBufPtr

	tw := tar.NewWriter(bw)
	normErr := normalizeTreeTar(ctx, br, tw, copyBuf)
	if normErr == nil {
		// Drain trailing tar zero-padding blocks to EOF strictly before cmd.Wait()
		// so git archive exits cleanly without EPIPE and Wait reports its true status.
		_, normErr = io.CopyBuffer(io.Discard, br, copyBuf)
	} else {
		_ = stdout.Close()
	}
	waitErr := waitGit(cmd, &stderr)
	if normErr != nil {
		return normErr
	}
	if waitErr != nil {
		return waitErr
	}
	// Finalize the tar EOF trailer and flush only after git archive exited cleanly.
	if err := tw.Close(); err != nil {
		return err
	}
	return bw.Flush()
}

func normalizeTreeTar(ctx context.Context, br *bufio.Reader, tw *tar.Writer, copyBuf []byte) error {
	tracker := &tarTrailerReader{r: br}
	tr := tar.NewReader(tracker)
	epoch := time.Unix(0, 0).UTC()
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		hdr, err := tr.Next()
		if errors.Is(err, io.EOF) {
			if tracker.hitEOF {
				return io.ErrUnexpectedEOF
			}
			return nil
		}
		if err != nil {
			return err
		}
		if hdr.Typeflag == tar.TypeXGlobalHeader {
			continue
		}
		out := *hdr
		out.ModTime = epoch
		out.AccessTime = time.Time{}
		out.ChangeTime = time.Time{}
		out.Uid = 0
		out.Gid = 0
		out.Uname = "root"
		out.Gname = "root"
		out.PAXRecords = nil
		out.Xattrs = nil
		out.Format = tar.FormatUnknown
		if err := tw.WriteHeader(&out); err != nil {
			return err
		}
		if out.Typeflag == tar.TypeReg && out.Size > 0 {
			if _, err := io.CopyBuffer(tw, tr, copyBuf); err != nil {
				return err
			}
		}
	}
}

func (s *Store) ExtractTreeTar(ctx context.Context, r io.Reader, destDir string) error {
	if err := os.MkdirAll(destDir, 0o755); err != nil {
		return err
	}
	root, err := os.OpenRoot(destDir)
	if err != nil {
		return err
	}
	defer root.Close()

	type directory struct {
		path string
		mode os.FileMode
	}
	var dirs []directory
	links := make(map[string]string)
	ensuredDirs := make(map[string]struct{})

	br := tarReaderPool.Get().(*bufio.Reader)
	br.Reset(r)
	defer func() {
		br.Reset(nil)
		tarReaderPool.Put(br)
	}()

	copyBufPtr := tarCopyBufPool.Get().(*[]byte)
	defer tarCopyBufPool.Put(copyBufPtr)
	copyBuf := *copyBufPtr

	tracker := &tarTrailerReader{r: br}
	reader := tar.NewReader(tracker)
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		header, err := reader.Next()
		if errors.Is(err, io.EOF) {
			if tracker.hitEOF {
				return io.ErrUnexpectedEOF
			}
			break
		}
		if err != nil {
			return err
		}
		name := header.Name
		if header.Typeflag == tar.TypeDir {
			name = strings.TrimSuffix(name, "/")
		}
		path := filepath.FromSlash(name)
		if !filepath.IsLocal(path) || filepath.Clean(path) != path || path == "." {
			return fmt.Errorf("invalid tar path %q", header.Name)
		}
		mode := header.FileInfo().Mode().Perm()
		switch header.Typeflag {
		case tar.TypeDir:
			if err := makeTarDirs(root, path, ensuredDirs); err != nil {
				return err
			}
			dirs = append(dirs, directory{path, mode})
		case tar.TypeReg:
			if err := makeTarDirs(root, filepath.Dir(path), ensuredDirs); err != nil {
				return err
			}
			if err := writeTarFile(root, path, mode, reader, copyBuf); err != nil {
				return err
			}
		case tar.TypeSymlink:
			if header.Linkname == "" || strings.ContainsRune(header.Linkname, 0) {
				return fmt.Errorf("invalid symlink target for %q", name)
			}
			if _, exists := links[path]; exists {
				return fmt.Errorf("duplicate tar entry %q", name)
			}
			if err := makeTarDirs(root, filepath.Dir(path), ensuredDirs); err != nil {
				return err
			}
			links[path] = header.Linkname
		default:
			return fmt.Errorf("unsupported tar entry type %d for %q", header.Typeflag, header.Name)
		}
	}

	// Check the complete link graph before creating links, including forward targets.
	readDestLink := domain.FSLinkReader(root.FS())
	for path, target := range links {
		if _, err := root.Lstat(path); !errors.Is(err, os.ErrNotExist) {
			if err != nil {
				return err
			}
			return fmt.Errorf("tar symlink path %q already exists", path)
		}
		if err := domain.CheckConfinedSymlink(path, target, func(path string) (string, error) {
			if target, exists := links[path]; exists {
				return target, nil
			}
			return readDestLink(path)
		}); err != nil {
			return fmt.Errorf("tar symlink %q: %w", path, err)
		}
	}
	if err := restoreTarLinks(root, links); err != nil {
		return err
	}

	// Finish child directories before applying a parent's final permissions.
	slices.SortStableFunc(dirs, func(a, b directory) int { return len(b.path) - len(a.path) })
	for _, dir := range dirs {
		file, err := root.Open(dir.path)
		if err != nil {
			return err
		}
		if err := errors.Join(file.Chmod(dir.mode), file.Close()); err != nil {
			return err
		}
	}
	return nil
}

func restoreTarLinks(root *os.Root, links map[string]string) (err error) {
	var created []string
	defer func() {
		if err != nil {
			for _, path := range created {
				err = errors.Join(err, root.Remove(path))
			}
		}
	}()
	for path, target := range links {
		if err := root.Symlink(target, path); err != nil {
			return err
		}
		created = append(created, path)
	}
	// Use the filesystem's actual name lookup, which can equate different
	// spellings of a path that the archive's entry names treated distinctly.
	readLink := domain.FSLinkReader(root.FS())
	for _, path := range created {
		if err := domain.CheckConfinedSymlink(path, links[path], readLink); err != nil {
			return fmt.Errorf("tar symlink %q: %w", path, err)
		}
	}
	return nil
}

func makeTarDirs(root *os.Root, path string, ensured map[string]struct{}) error {
	if path == "." {
		return nil
	}
	if _, ok := ensured[path]; ok {
		return nil
	}
	var current string
	for part := range strings.SplitSeq(path, string(filepath.Separator)) {
		current = filepath.Join(current, part)
		if _, ok := ensured[current]; ok {
			continue
		}
		err := root.Mkdir(current, 0o755)
		if errors.Is(err, os.ErrExist) {
			info, err := root.Lstat(current)
			if err != nil {
				return err
			}
			if !info.IsDir() {
				return fmt.Errorf("tar directory %q is not a directory", current)
			}
		} else if err != nil {
			return err
		}
		ensured[current] = struct{}{}
	}
	return nil
}

// plainWriter hides io.ReaderFrom (such as *os.File.ReadFrom) so io.CopyBuffer
// actually uses the caller's reusable buffer instead of allocating a 32 KiB
// buffer per file inside os.File.ReadFrom's fallback path.
type plainWriter struct {
	w io.Writer
}

func (p plainWriter) Write(b []byte) (int, error) {
	return p.w.Write(b)
}

func writeTarFile(root *os.Root, path string, mode os.FileMode, r io.Reader, copyBuf []byte) error {
	file, err := root.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return err
	}
	_, err = io.CopyBuffer(plainWriter{file}, r, copyBuf)
	if err == nil {
		err = file.Chmod(mode)
	}
	err = errors.Join(err, file.Close())
	if err != nil {
		return errors.Join(err, root.Remove(path))
	}
	return nil
}
