package transport

import (
	"context"
	"fmt"
	"io"
	"net"
	"path/filepath"
	"sync"
)

var streamBuffers = sync.Pool{New: func() any { return new([256 * 1024]byte) }}

func copyStream(dst io.Writer, src io.Reader) (int64, error) {
	buf := streamBuffers.Get().(*[256 * 1024]byte)
	defer streamBuffers.Put(buf)
	// Keep file and socket fast-path fallbacks from allocating their own buffers.
	return io.CopyBuffer(struct{ io.Writer }{dst}, struct{ io.Reader }{src}, buf[:])
}

func WorkerSocketPath(workRoot string) string {
	return filepath.Join(workRoot, "worker.sock")
}

func ProxyStdio(ctx context.Context, socketPath string, stdin io.Reader, stdout io.Writer) error {
	var dialer net.Dialer
	conn, err := dialer.DialContext(ctx, "unix", socketPath)
	if err != nil {
		return fmt.Errorf("worker socket unavailable: %s: %w", socketPath, err)
	}
	defer conn.Close()

	stdinErr := make(chan error, 1)
	go func() {
		if _, err := copyStream(conn, stdin); err != nil {
			stdinErr <- err
			return
		}
		// Keep the read half open to drain any reply sent after stdin EOF.
		_ = conn.(*net.UnixConn).CloseWrite()
	}()
	stdoutDone := make(chan error, 1)
	go func() {
		_, err := copyStream(stdout, conn)
		stdoutDone <- err
	}()

	select {
	case err := <-stdoutDone:
		return err
	case err := <-stdinErr:
		return err
	case <-ctx.Done():
		return ctx.Err()
	}
}
