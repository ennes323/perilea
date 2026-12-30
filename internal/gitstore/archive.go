package gitstore

import (
	"archive/tar"
	"bufio"
	"bytes"
	"context"
	"errors"
	"io"
	"sync"
	"time"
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
