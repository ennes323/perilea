package transport

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/ennes323/perilea/internal/domain"
)

const (
	sshCloseGrace = 500 * time.Millisecond
	sshExitWait   = 2 * time.Second
)

type SSHOptions struct {
	Target       string
	WorkRoot     string
	SSHBinary    string
	ControlConns int
	BulkConns    int
}

type SSHError struct {
	Stage    string
	ExitCode int
	Stderr   string
}

func (e *SSHError) Error() string {
	if e.Stderr == "" {
		return fmt.Sprintf("%s (exit %d)", e.Stage, e.ExitCode)
	}
	return fmt.Sprintf("%s (exit %d): %s", e.Stage, e.ExitCode, strings.TrimSpace(e.Stderr))
}

func SSHOptionArgs() []string {
	return []string{"-o", "BatchMode=yes", "-o", "ConnectTimeout=10", "-o", "ServerAliveInterval=5", "-o", "ServerAliveCountMax=2", "-o", "ControlPath=none"}
}

func (opts SSHOptions) commandArgs(action string) (string, []string, error) {
	if err := domain.ValidateSSHTarget(opts.Target); err != nil {
		return "", nil, fmt.Errorf("configure worker SSH: %w", err)
	}
	if err := domain.ValidateRemoteWorkRoot(opts.WorkRoot); err != nil {
		return "", nil, fmt.Errorf("configure worker SSH: %w", err)
	}
	binary := opts.SSHBinary
	if binary == "" {
		binary = "ssh"
	}
	remoteCmd := `sh -c 'r=$1; if [ -x "$r/bin/perilea" ]; then exec "$r/bin/perilea" ` + action + `; fi; exec perilea ` + action + `' sh '` + opts.WorkRoot + `'`
	return binary, append(SSHOptionArgs(), "-T", "--", opts.Target, remoteCmd), nil
}

func NewSSHWorkerClient(opts SSHOptions) (*WorkerClient, error) {
	binary, argv, err := opts.commandArgs(`worker dial-stdio --root "$r"`)
	if err != nil {
		return nil, err
	}
	if opts.ControlConns <= 0 {
		opts.ControlConns = 4
	}
	if opts.BulkConns <= 0 {
		opts.BulkConns = 2
	}

	var mu sync.Mutex
	var closed bool
	active := make(map[*sshConn]struct{})
	untrack := func(conn *sshConn) {
		mu.Lock()
		delete(active, conn)
		mu.Unlock()
	}
	dial := func(ctx context.Context, _, _ string) (net.Conn, error) {
		mu.Lock()
		defer mu.Unlock()
		if closed {
			return nil, net.ErrClosed
		}
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		// The pool owns the tunnel after dialing, including across request cancellations.
		conn, err := startSSHConn(exec.Command(binary, argv...), sshAddr(opts.Target), untrack)
		if err != nil {
			return nil, err
		}
		active[conn] = struct{}{}
		return conn, nil
	}
	transport := func(conns int) *http.Transport {
		return &http.Transport{
			DialContext:         dial,
			MaxConnsPerHost:     conns,
			MaxIdleConnsPerHost: conns,
			IdleConnTimeout:     15 * time.Minute,
		}
	}
	h2Transport := func() *http.Transport {
		tr := transport(1)
		tr.Protocols = new(http.Protocols)
		tr.Protocols.SetUnencryptedHTTP2(true)
		tr.HTTP2 = &http.HTTP2Config{StrictMaxConcurrentRequests: true}
		return tr
	}
	pools := &sshHTTPPools{}
	pools.control = sshHTTPTransport{pools: pools, legacy: transport(opts.ControlConns), h2: h2Transport()}
	pools.bulk = sshHTTPTransport{pools: pools, legacy: transport(opts.BulkConns), h2: h2Transport()}
	closeLive := func() error {
		mu.Lock()
		closed = true
		conns := make([]*sshConn, 0, len(active))
		for conn := range active {
			conns = append(conns, conn)
		}
		mu.Unlock()
		var closing sync.WaitGroup
		for _, conn := range conns {
			closing.Go(func() { _ = conn.Close() })
		}
		closing.Wait()
		return nil
	}
	control := &http.Client{Transport: &pools.control}
	bulk := &http.Client{Transport: &pools.bulk}
	return newWorkerClient(unixBaseURL, control, bulk, closeLive), nil
}

type sshHTTPPools struct {
	h2c           atomic.Bool
	control, bulk sshHTTPTransport
}

type sshHTTPTransport struct {
	pools      *sshHTTPPools
	legacy, h2 *http.Transport
}

func (t *sshHTTPTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	if t.pools.h2c.Load() {
		return t.h2.RoundTrip(req)
	}
	resp, err := t.legacy.RoundTrip(req)
	if resp != nil && resp.Header.Get(h2cCapabilityHeader) == "1" && t.pools.h2c.CompareAndSwap(false, true) {
		t.pools.control.legacy.CloseIdleConnections()
		t.pools.bulk.legacy.CloseIdleConnections()
	} else if t.pools.h2c.Load() {
		t.legacy.CloseIdleConnections()
	}
	return resp, err
}

func (t *sshHTTPTransport) CloseIdleConnections() {
	t.legacy.CloseIdleConnections()
	t.h2.CloseIdleConnections()
}

func CheckSSH(ctx context.Context, opts SSHOptions) (string, error) {
	binary, argv, err := opts.commandArgs("version")
	if err != nil {
		return "", err
	}
	cmd := exec.CommandContext(ctx, binary, argv...)
	var stderr sshStderrTail
	cmd.Stderr = &stderr
	cmd.WaitDelay = sshCloseGrace
	stdout, err := cmd.Output()
	if err != nil {
		if ctx.Err() != nil {
			return "", ctx.Err()
		}
		return "", classifySSHError(err, stderr.String())
	}
	return strings.TrimSpace(string(stdout)), nil
}

type sshConn struct {
	stdin  *os.File
	stdout *os.File
	remote sshAddr
	cmd    *exec.Cmd
	stderr sshStderrTail
	done   chan struct{}
	// Closing done publishes the wait result and the final stderr tail.
	waitErr   error
	closeOnce sync.Once
	onClose   func(*sshConn)
}

func startSSHConn(cmd *exec.Cmd, remote sshAddr, onClose func(*sshConn)) (*sshConn, error) {
	childStdin, stdin, err := os.Pipe()
	if err != nil {
		return nil, fmt.Errorf("open SSH stdin pipe: %w", err)
	}
	defer childStdin.Close()
	stdout, childStdout, err := os.Pipe()
	if err != nil {
		_ = stdin.Close()
		return nil, fmt.Errorf("open SSH stdout pipe: %w", err)
	}
	defer childStdout.Close()

	conn := &sshConn{stdin: stdin, stdout: stdout, remote: remote, cmd: cmd, done: make(chan struct{}), onClose: onClose}
	cmd.Stdin = childStdin
	cmd.Stdout = childStdout
	cmd.Stderr = &conn.stderr
	cmd.WaitDelay = sshCloseGrace
	if err := cmd.Start(); err != nil {
		_ = stdin.Close()
		_ = stdout.Close()
		return nil, classifySSHError(err, "")
	}
	go func() {
		conn.waitErr = cmd.Wait()
		close(conn.done)
	}()
	return conn, nil
}

func (c *sshConn) pipeError(err error) error {
	timer := time.NewTimer(sshExitWait)
	defer timer.Stop()
	select {
	case <-c.done:
		if c.waitErr != nil {
			return classifySSHError(c.waitErr, c.stderr.String())
		}
	case <-timer.C:
	}
	return err
}

func (c *sshConn) Read(p []byte) (int, error) {
	n, err := c.stdout.Read(p)
	if err == io.EOF {
		err = c.pipeError(err)
	}
	return n, err
}

func (c *sshConn) Write(p []byte) (int, error) {
	n, err := c.stdin.Write(p)
	if errors.Is(err, syscall.EPIPE) {
		// An early SSH failure can reach the HTTP writer before the reader sees EOF.
		err = c.pipeError(err)
	}
	return n, err
}

func (c *sshConn) CloseWrite() error {
	err := c.stdin.Close()
	if errors.Is(err, os.ErrClosed) {
		return nil
	}
	return err
}

func (c *sshConn) Close() error {
	c.closeOnce.Do(func() {
		_ = c.CloseWrite()
		timer := time.NewTimer(sshCloseGrace)
		defer timer.Stop()
		select {
		case <-c.done:
		case <-timer.C:
			_ = c.cmd.Process.Kill()
			<-c.done
		}
		_ = c.stdout.Close()
		c.onClose(c)
	})
	return nil
}

func (c *sshConn) LocalAddr() net.Addr  { return sshAddr("localhost") }
func (c *sshConn) RemoteAddr() net.Addr { return c.remote }

func (c *sshConn) SetDeadline(t time.Time) error {
	return errors.Join(c.SetReadDeadline(t), c.SetWriteDeadline(t))
}

func (c *sshConn) SetReadDeadline(t time.Time) error  { return c.stdout.SetReadDeadline(t) }
func (c *sshConn) SetWriteDeadline(t time.Time) error { return c.stdin.SetWriteDeadline(t) }

type sshAddr string

func (a sshAddr) Network() string { return "ssh" }
func (a sshAddr) String() string  { return string(a) }

type sshStderrTail struct {
	buf  [8 * 1024]byte
	used int
}

func (b *sshStderrTail) Write(p []byte) (int, error) {
	n := len(p)
	if n >= len(b.buf) {
		b.used = copy(b.buf[:], p[n-len(b.buf):])
		return n, nil
	}
	if discarded := b.used + n - len(b.buf); discarded > 0 {
		b.used = copy(b.buf[:], b.buf[discarded:b.used])
	}
	b.used += copy(b.buf[b.used:], p)
	return n, nil
}

func (b *sshStderrTail) String() string { return string(b.buf[:b.used]) }

func classifySSHError(err error, stderr string) *SSHError {
	failure := &SSHError{Stage: "ssh", ExitCode: -1, Stderr: stderr}
	var exit *exec.ExitError
	if !errors.As(err, &exit) {
		if stderr == "" {
			failure.Stderr = err.Error()
		}
		return failure
	}
	failure.ExitCode = exit.ExitCode()
	switch {
	case failure.ExitCode == 255:
	case failure.ExitCode == 126 || failure.ExitCode == 127:
		failure.Stage = "remote-binary"
	case strings.Contains(stderr, "worker socket unavailable"):
		failure.Stage = "worker-socket"
	}
	return failure
}
