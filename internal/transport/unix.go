package transport

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/ennes323/perilea/internal/domain"
)

// EnsureServiceRoot restricts the dedicated directory containing a daemon socket.
// Reject aliases of shared roots before changing permissions.
func EnsureServiceRoot(path string) error {
	if err := os.MkdirAll(path, 0700); err != nil {
		return err
	}
	dir, err := os.Open(path)
	if err != nil {
		return err
	}
	defer dir.Close()
	info, err := dir.Stat()
	if err != nil {
		return err
	}
	if !info.IsDir() {
		return fmt.Errorf("%s is not a directory", path)
	}
	sharedRoots := []string{"/", "/tmp", "/var/tmp", os.TempDir()}
	if home, err := os.UserHomeDir(); err == nil {
		sharedRoots = append(sharedRoots, home)
	}
	for _, shared := range sharedRoots {
		if other, e := os.Stat(shared); e == nil && os.SameFile(info, other) {
			return fmt.Errorf("%w: service requires a dedicated directory: %s", domain.ErrInvalidArgument, path)
		}
	}
	return dir.Chmod(0700)
}

const unixBaseURL = "http://unix"
const h2cCapabilityHeader = "X-Perilea-H2C"

// ValidateUnixSocketPath checks the platform byte limit before dialing or listening.
func ValidateUnixSocketPath(socketPath string) error {
	if socketPath == "" {
		return fmt.Errorf("%w: empty socket path", domain.ErrInvalidArgument)
	}
	if limit := len(syscall.RawSockaddrUnix{}.Path) - 1; len(socketPath) > limit {
		return fmt.Errorf("%w: Unix socket path %q is %d bytes (limit %d bytes), shorten the Worker root (--root or --work-root), Hub home (--home or --hub-home), or PERILEA_HOME", domain.ErrInvalidArgument, socketPath, len(socketPath), limit)
	}
	return nil
}

func ListenUnix(socketPath string) (net.Listener, error) {
	if err := ValidateUnixSocketPath(socketPath); err != nil {
		return nil, err
	}
	if err := os.MkdirAll(filepath.Dir(socketPath), 0o700); err != nil {
		return nil, err
	}
	info, err := os.Lstat(socketPath)
	switch {
	case err == nil:
		if info.Mode()&os.ModeSocket == 0 {
			return nil, fmt.Errorf("%w: path is not a Unix socket: %s", domain.ErrConflict, socketPath)
		}
		conn, err := net.DialTimeout("unix", socketPath, 250*time.Millisecond)
		switch {
		case err == nil:
			conn.Close()
			return nil, fmt.Errorf("%w: socket already in use: %s", domain.ErrConflict, socketPath)
		case errors.Is(err, syscall.ECONNREFUSED):
			// A failed dial alone does not establish that the listener is stale.
			current, err := os.Lstat(socketPath)
			if err != nil {
				return nil, err
			}
			if !os.SameFile(info, current) {
				return nil, fmt.Errorf("%w: socket changed during stale check: %s", domain.ErrConflict, socketPath)
			}
			if err := os.Remove(socketPath); err != nil {
				return nil, err
			}
		case !errors.Is(err, os.ErrNotExist):
			return nil, fmt.Errorf("check Unix socket: %w", err)
		}
	case !errors.Is(err, os.ErrNotExist):
		return nil, err
	}

	listener, err := net.Listen("unix", socketPath)
	if err != nil {
		return nil, err
	}
	if err := os.Chmod(socketPath, 0o600); err != nil {
		listener.Close()
		return nil, err
	}
	info, err = os.Lstat(socketPath)
	if err != nil {
		listener.Close()
		return nil, err
	}
	if info.Mode()&os.ModeSocket == 0 || info.Mode().Perm() != 0o600 {
		listener.Close()
		return nil, fmt.Errorf("could not secure Unix socket: %s", socketPath)
	}
	return listener, nil
}

func NewUnixHTTPClient(socketPath string, timeout time.Duration) *http.Client {
	dialer := &net.Dialer{}
	tr := &http.Transport{
		MaxIdleConns:        64,
		MaxIdleConnsPerHost: 16,
		DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
			return dialer.DialContext(ctx, "unix", socketPath)
		},
	}
	return &http.Client{Transport: tr, Timeout: timeout}
}

type UnixServer struct {
	server     *http.Server
	listener   net.Listener
	socketPath string

	mu       sync.Mutex
	newConns map[net.Conn]struct{}
	pending  atomic.Int64
	closing  bool
}

func NewUnixServer(socketPath string, handler http.Handler) (*UnixServer, error) {
	listener, err := ListenUnix(socketPath)
	if err != nil {
		return nil, err
	}
	s := &UnixServer{
		listener:   listener,
		socketPath: socketPath,
		newConns:   make(map[net.Conn]struct{}),
	}
	protocols := new(http.Protocols)
	protocols.SetHTTP1(true)
	protocols.SetUnencryptedHTTP2(true)
	if handler == nil {
		handler = http.DefaultServeMux
	}
	s.server = &http.Server{
		Protocols: protocols,
		Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.ProtoMajor == 1 {
				w.Header().Set(h2cCapabilityHeader, "1")
			}
			handler.ServeHTTP(w, r)
		}),
		ConnState: func(c net.Conn, state http.ConnState) {
			if state != http.StateNew && s.pending.Load() == 0 {
				return
			}
			s.mu.Lock()
			defer s.mu.Unlock()
			if state == http.StateNew {
				if s.closing {
					_ = c.Close()
					return
				}
				s.newConns[c] = struct{}{}
				s.pending.Add(1)
				return
			}
			if _, waiting := s.newConns[c]; waiting {
				delete(s.newConns, c)
				s.pending.Add(-1)
			}
		},
	}
	return s, nil
}

func (s *UnixServer) Serve() error {
	if err := s.server.Serve(s.listener); !errors.Is(err, http.ErrServerClosed) {
		return err
	}
	return nil
}

func (s *UnixServer) Shutdown(ctx context.Context) error {
	// Close connections still in StateNew (no request started yet) so speculative
	// idle client dials cannot stall http.Server.Shutdown while active requests drain.
	s.mu.Lock()
	s.closing = true
	for c := range s.newConns {
		_ = c.Close()
	}
	clear(s.newConns)
	s.pending.Store(0)
	s.mu.Unlock()

	err := s.server.Shutdown(ctx)
	if err != nil {
		_ = s.server.Close()
	}
	// Shutdown only closes listeners registered by Serve.
	closeErr := s.listener.Close()
	if errors.Is(closeErr, net.ErrClosed) {
		closeErr = nil
	}
	return errors.Join(err, closeErr)
}

func (s *UnixServer) SocketPath() string {
	return s.socketPath
}
