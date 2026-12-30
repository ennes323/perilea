package worker

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"syscall"
	"time"

	"golang.org/x/sys/unix"

	"github.com/ennes323/perilea/internal/domain"
	"github.com/ennes323/perilea/internal/transport"
)

type RunDiskSpec struct {
	Spec       transport.RunSpec `json:"spec"`
	WorkDir    string            `json:"work_dir"`
	OutDir     string            `json:"out_dir"`
	WeightsDir string            `json:"weights_dir"`
	LogPath    string            `json:"log_path"`
	Argv       []string          `json:"argv"`
	// Env is the complete environment that older Workers stored. A shim uses it as is when it is set.
	Env []string `json:"env,omitempty"`
	// EnvOverlay holds the variables Perilea sets. The shim adds them to its own environment, so the
	// parent environment is not stored.
	EnvOverlay map[string]string `json:"env_overlay,omitempty"`
}

type RunStateFile struct {
	RunID           string           `json:"run_id"`
	Status          domain.RunStatus `json:"status"`
	StateSeq        int64            `json:"state_seq"`
	ShimPID         int              `json:"shim_pid"`
	PID             int              `json:"pid"`
	PGID            int              `json:"pgid"`
	StartTime       *time.Time       `json:"start_time"`
	CancelRequested bool             `json:"cancel_requested"`
	FailureReason   string           `json:"failure_reason"`
}

type RunExitFile struct {
	RunID         string    `json:"run_id"`
	ExitCode      int       `json:"exit_code"`
	TermSignal    string    `json:"term_signal"`
	EndedAt       time.Time `json:"ended_at"`
	FailureReason string    `json:"failure_reason"`
}

const (
	specFile     = "spec.json"
	stateFile    = "state.json"
	exitFile     = "exit.json"
	cancelFile   = "cancel.requested"
	drainFile    = "cancel.drain"
	deadlineFile = "cancel.deadline"
	logFile      = "output.log"
)

// A failed directory barrier cannot roll back a visible name. In particular,
// never retry a create-only exit publication after a successful link.
type publishedSyncError struct {
	path  string
	cause error
}

func (e *publishedSyncError) Error() string {
	return fmt.Sprintf("published %s but could not sync its directory: %v", e.path, e.cause)
}
func (e *publishedSyncError) Unwrap() error { return e.cause }
func isPublished(err error) bool {
	var e *publishedSyncError
	return errors.As(err, &e)
}

var syncControlDir = func(path string) error {
	return syncControlDirWith(path, (*os.File).Sync)
}

func syncControlDirWith(path string, syncDir func(*os.File) error) error {
	dir, err := os.Open(filepath.Dir(path))
	if err != nil {
		return err
	}
	// Some filesystems support file fsync but reject directory fsync.
	// Do not suppress errors opening or closing the directory.
	err = syncDir(dir)
	if errors.Is(err, syscall.EINVAL) || errors.Is(err, syscall.ENOTSUP) || errors.Is(err, errors.ErrUnsupported) {
		err = nil
	}
	return errors.Join(err, dir.Close())
}

func syncPublished(path string) error {
	var err error
	for range 3 {
		if err = syncControlDir(path); err == nil {
			return nil
		}
	}
	return &publishedSyncError{path, err}
}

func writeJSONAtomic(path string, value any) error {
	return writeJSONWithLink(path, value, os.Link)
}

func writeJSONWithLink(path string, value any, link func(string, string) error) error {
	file, err := os.CreateTemp(filepath.Dir(path), ".json-*")
	if err != nil {
		return err
	}
	defer os.Remove(file.Name())
	if err := encodeAndClose(file, value); err != nil {
		return err
	}
	// A recovering Worker may synthesize a launch failure, but must never
	// replace a shim's exit if it won the race after the last read.
	if filepath.Base(path) != exitFile {
		if err := os.Rename(file.Name(), path); err != nil {
			return err
		}
		return syncPublished(path)
	}
	err = link(file.Name(), path)
	if err == nil {
		return syncPublished(path)
	}
	if errors.Is(err, os.ErrExist) {
		return err
	}
	if !errors.Is(err, syscall.EPERM) && !errors.Is(err, syscall.EOPNOTSUPP) &&
		!errors.Is(err, syscall.ENOTSUP) && !errors.Is(err, syscall.EXDEV) && !errors.Is(err, syscall.ENOSYS) {
		return err
	}

	// On filesystems without hard links, exclusive creation still fences
	// competing publishers. Sync both the record and its directory entry.
	if err := writeJSON(path, value); err != nil {
		return err
	}
	return syncPublished(path)
}

// writeJSON creates a new control file without replacing an existing one.
func writeJSON(path string, value any) error {
	file, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if err != nil {
		return err
	}
	if err := encodeAndClose(file, value); err != nil {
		// Do not let a partial record block the shim's next publication attempt.
		return errors.Join(err, os.Remove(path))
	}
	return nil
}

func encodeAndClose(file *os.File, value any) error {
	err := json.NewEncoder(file).Encode(value)
	if err == nil {
		err = file.Sync()
	}
	return errors.Join(err, file.Close())
}

const maxControlFileBytes = 4 << 20 // 4 MiB cap for spec.json / state.json / exit.json

func readJSON(path string, value any) error {
	root, err := os.OpenRoot(filepath.Dir(path))
	if err != nil {
		return err
	}
	defer root.Close()
	return readJSONIn(root, filepath.Base(path), value)
}

func readJSONIn(root *os.Root, name string, value any) error {
	linfo, err := root.Lstat(name)
	if err != nil {
		return err
	}
	if !linfo.Mode().IsRegular() {
		return fmt.Errorf("%w: control file %s is not a regular file", domain.ErrInvalidArgument, name)
	}
	file, err := root.OpenFile(name, os.O_RDONLY|syscall.O_NONBLOCK, 0)
	if err != nil {
		return err
	}
	defer file.Close()
	info, err := file.Stat()
	if err != nil {
		return err
	}
	if !info.Mode().IsRegular() {
		return fmt.Errorf("%w: control file %s is not a regular file", domain.ErrInvalidArgument, name)
	}
	data, err := io.ReadAll(io.LimitReader(file, maxControlFileBytes+1))
	if err != nil {
		return err
	}
	if int64(len(data)) > maxControlFileBytes {
		return fmt.Errorf("%w: control file %s exceeds %d bytes", domain.ErrInvalidArgument, name, maxControlFileBytes)
	}
	if err := json.Unmarshal(data, value); err != nil {
		return fmt.Errorf("%w: decode %s: %w", domain.ErrInvalidArgument, filepath.Join(root.Name(), name), err)
	}
	return nil
}

func cancelRequestedBefore(runDir string, deadline time.Time) (bool, error) {
	info, err := os.Stat(filepath.Join(runDir, cancelFile))
	if errors.Is(err, os.ErrNotExist) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return deadline.IsZero() || !info.ModTime().After(deadline), nil
}

func (exit RunExitFile) status(cancelRequested bool) domain.RunStatus {
	switch {
	case exit.ExitCode == 0 && exit.TermSignal == "":
		return domain.RunStatusSucceeded
	case cancelRequested:
		return domain.RunStatusCancelled
	default:
		return domain.RunStatusFailed
	}
}

func finishRun(runDir string, state RunStateFile, exit RunExitFile) error {
	// The shim still owns the inherited lease. Only retry publication of
	// the immutable exit, never the workload or the cancellation decision.
	return publishRunExit(runDir, state, exit, 5)
}

func publishRunExit(runDir string, state RunStateFile, exit RunExitFile, retries int) error {
	cancelled, markerErr := cancelRequestedBefore(runDir, exit.EndedAt)
	state.CancelRequested = state.CancelRequested || cancelled
	state.Status = exit.status(state.CancelRequested)
	state.StateSeq = 3
	state.FailureReason = exit.FailureReason
	for delay := 50 * time.Millisecond; ; delay *= 2 {
		err := writeJSONAtomic(filepath.Join(runDir, exitFile), exit)
		if err == nil || isPublished(err) {
			markerErr = errors.Join(markerErr, err)
			break
		}
		if retries == 0 || errors.Is(err, os.ErrExist) {
			return errors.Join(markerErr, err)
		}
		retries--
		time.Sleep(delay)
	}
	return errors.Join(markerErr, writeJSONAtomic(filepath.Join(runDir, stateFile), state))
}

func RunShim(ctx context.Context, runDir string) error {
	return runShim(ctx, runDir, 10*time.Second, nil)
}

func runShim(ctx context.Context, runDir string, grace time.Duration, observe func(string, int)) error {
	var diskSpec RunDiskSpec
	if err := readJSON(filepath.Join(runDir, specFile), &diskSpec); err != nil {
		return err
	}
	state := RunStateFile{RunID: diskSpec.Spec.RunID, ShimPID: os.Getpid()}
	fail := func(err error) error {
		exit := RunExitFile{RunID: state.RunID, ExitCode: -1, EndedAt: time.Now().UTC(), FailureReason: err.Error()}
		return errors.Join(err, finishRun(runDir, state, exit))
	}
	if err := ctx.Err(); err != nil {
		return fail(err)
	}
	if cancelled, err := cancelRequestedBefore(runDir, time.Time{}); err != nil {
		return fail(err)
	} else if cancelled {
		return finishRun(runDir, state, RunExitFile{
			RunID: state.RunID, ExitCode: -1, EndedAt: time.Now().UTC(),
		})
	}
	if len(diskSpec.Argv) == 0 {
		return fail(fmt.Errorf("%w: missing workload argv", domain.ErrInvalidArgument))
	}
	log, err := os.OpenFile(diskSpec.LogPath, os.O_CREATE|os.O_WRONLY|os.O_APPEND|syscall.O_NOFOLLOW, 0o600)
	if err != nil {
		return fail(err)
	}
	defer log.Close()
	if err := log.Chmod(0600); err != nil {
		return fail(err)
	}

	cmd, stateErr := launchWorkload(ctx, runDir, log, &state, observe)
	if cmd == nil {
		state.PID, state.PGID = 0, 0
		return fail(stateErr)
	}
	waitErr := cmd.Wait()
	exit := RunExitFile{RunID: state.RunID, ExitCode: -1, EndedAt: time.Now().UTC()}
	if cmd.ProcessState != nil {
		status := cmd.ProcessState.Sys().(syscall.WaitStatus)
		if status.Signaled() {
			exit.TermSignal = signalName(status.Signal())
		} else if status.Exited() {
			exit.ExitCode = status.ExitStatus()
		}
	}
	var exitErr *exec.ExitError
	if waitErr != nil && !errors.As(waitErr, &exitErr) {
		exit.FailureReason = waitErr.Error()
	}
	// EndedAt belongs to the leader. A cancellation during cleanup must
	// not move the cutoff used by finishRun and exit-record recovery.
	hostProcesses.drainGroup(runDir, state, grace)
	return errors.Join(stateErr, finishRun(runDir, state, exit))
}

// The private argv[0] allows any binary embedding RunShim (including a
// test binary) to re-exec itself without exposing a new CLI command. Do
// not give the helper workload-supplied environment variables before the
// gate opens. Even the dynamic loader must not run workload code early.
const gateArg0 = "perilea-internal-gated-exec"

func init() {
	if len(os.Args) != 2 || os.Args[0] != gateArg0 {
		return
	}
	gate := os.NewFile(3, "startup gate")
	report := os.NewFile(4, "exec error")
	syscall.CloseOnExec(4)
	if err := execGated(os.Args[1], gate); err != nil {
		_, _ = fmt.Fprint(report, err)
	}
	os.Exit(1)
}

func execGated(runDir string, gate *os.File) error {
	// EOF without exactly one release byte means the shim died or aborted.
	token, err := io.ReadAll(io.LimitReader(gate, 2))
	if closeErr := gate.Close(); err != nil || closeErr != nil {
		return errors.Join(err, closeErr)
	}
	if string(token) != "!" {
		return errors.New("workload launch not authorized")
	}
	var diskSpec RunDiskSpec
	if err := readJSON(filepath.Join(runDir, specFile), &diskSpec); err != nil {
		return err
	}
	if len(diskSpec.Argv) == 0 {
		return errors.New("missing workload argv")
	}
	env := diskSpec.Env
	if len(env) == 0 {
		env = mergeEnv(inheritedEnv(os.Environ()), diskSpec.EnvOverlay)
	}
	// exec.Command looks up bare names in the shim's PATH before cmd.Env is set.
	program := diskSpec.Argv[0]
	if !strings.ContainsRune(program, filepath.Separator) {
		var path string
		for _, entry := range env {
			if value, ok := strings.CutPrefix(entry, "PATH="); ok {
				path = value // Like exec.Cmd, use the last value in legacy environments.
			}
		}
		program = lookPathIn(path, program)
		if program == "" {
			return fmt.Errorf("exec: %q: %w", diskSpec.Argv[0], exec.ErrNotFound)
		}
	}

	if cancelled, err := cancelRequestedBefore(runDir, time.Time{}); err != nil {
		return err
	} else if cancelled {
		return context.Canceled
	}
	if diskSpec.WorkDir != "" {
		if err := os.Chdir(diskSpec.WorkDir); err != nil {
			return err
		}
	}
	// Match exec.Cmd's last-value-wins behavior for legacy environments.
	env = (&exec.Cmd{Env: env}).Environ()
	return &os.PathError{Op: "exec", Path: program, Err: syscall.Exec(program, diskSpec.Argv, env)}
}

// The helper owns its final PID and process group before authorization.
// Its stdin is /dev/null. Neither the shim lease nor a pipe sits on the
// workload's stdin/stdout/stderr. fd 4 closes atomically on successful exec.
func launchWorkload(ctx context.Context, dir string, log *os.File, state *RunStateFile, observe func(string, int)) (*exec.Cmd, error) {
	self, err := os.Executable()
	if err != nil {
		return nil, err
	}
	gate, release, err := os.Pipe()
	if err != nil {
		return nil, err
	}
	defer gate.Close()
	defer release.Close()
	result, report, err := os.Pipe()
	if err != nil {
		return nil, err
	}
	defer result.Close()
	defer report.Close()
	cmd := exec.Command(self, dir)
	cmd.Args[0] = gateArg0
	cmd.ExtraFiles = []*os.File{gate, report}
	cmd.Stdout, cmd.Stderr = log, log
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	if err := cmd.Start(); err != nil {
		return nil, err
	}
	gate.Close()
	report.Close()
	abort := func(err error) (*exec.Cmd, error) {
		release.Close()
		result.Close()
		_ = cmd.Wait()
		return nil, err
	}
	pid := cmd.Process.Pid
	if observe != nil {
		observe("spawned", pid)
	}
	pgid, err := syscall.Getpgid(pid)
	if err != nil || pgid != pid {
		return abort(fmt.Errorf("verify helper process group %d: got %d (%v)", pid, pgid, err))
	}
	sid, err := unix.Getsid(pid)
	own, ownErr := unix.Getsid(0)
	if err != nil || ownErr != nil || sid != own {
		return abort(fmt.Errorf("verify helper session %d: got %d (%v)", own, sid, errors.Join(err, ownErr)))
	}
	state.PID, state.PGID = pid, pgid
	state.Status, state.StateSeq = domain.RunStatusPreparing, 1
	path := filepath.Join(dir, stateFile)
	stateErr := writeJSONAtomic(path, *state)
	if stateErr != nil && !isPublished(stateErr) {
		return abort(stateErr)
	}
	if observe != nil {
		observe("published", pid)
	}
	if err := ctx.Err(); err != nil {
		return abort(err)
	}
	if cancelled, err := cancelRequestedBefore(dir, time.Time{}); err != nil {
		return abort(err)
	} else if cancelled {
		return abort(context.Canceled)
	}
	if _, err := release.Write([]byte{'!'}); err != nil {
		return abort(err)
	}
	release.Close()
	if observe != nil {
		observe("released", pid)
	}
	message, readErr := io.ReadAll(result)
	if len(message) > 0 {
		return abort(errors.New(string(message)))
	}
	// Once released, an ambiguous acknowledgement cannot authorize a
	// launch failure or a kill. Keep supervising the published group.
	started := time.Now().UTC()
	state.Status, state.StateSeq, state.StartTime = domain.RunStatusRunning, 2, &started
	return cmd, errors.Join(stateErr, readErr, writeJSONAtomic(path, *state))
}

const defaultCancelTimeout = 30 * time.Second

type cancelMarker struct {
	DeadlineAt time.Time `json:"deadline_at"`
}

func markerDeadline(path string, info os.FileInfo) time.Time {
	var marker cancelMarker
	// Older Workers wrote empty markers. A crash can also interrupt a write.
	if readJSON(path, &marker) != nil || marker.DeadlineAt.IsZero() {
		return info.ModTime().Add(defaultCancelTimeout)
	}
	return marker.DeadlineAt
}

func cancelDeadline(dir string) (time.Time, error) {
	var deadline time.Time
	for _, name := range []string{cancelFile, drainFile, deadlineFile} {
		path := filepath.Join(dir, name)
		info, err := os.Lstat(path)
		if errors.Is(err, os.ErrNotExist) {
			continue
		}
		if err != nil {
			return time.Time{}, err
		}
		candidate := markerDeadline(path, info)
		if deadline.IsZero() || candidate.Before(deadline) {
			deadline = candidate
		}
	}
	return deadline, nil
}

// The shim owns this session and has reaped the leader. Keep the run
// lease on inspection errors and recheck membership before each signal.
func (p processTable) drainGroup(dir string, state RunStateFile, grace time.Duration) {
	var deadline, earliest time.Time
	delay := pollInterval / 2
	for ; ; time.Sleep(delay) {
		live, err := p.liveDescendants(state)
		if err == nil && !live {
			_ = os.Remove(filepath.Join(dir, drainFile))
			return
		}
		delay = min(delay*2, 250*time.Millisecond)
		if err != nil {
			continue
		}
		// Allow a live Worker to finish its own verification and SIGKILL.
		// A late cancel replaces the normal grace period, even if shorter.
		cancel, err := cancelDeadline(dir)
		if err != nil {
			continue
		}
		if !cancel.IsZero() && (earliest.IsZero() || cancel.Before(earliest)) {
			earliest = cancel
			deadline = cancel.Add(500 * time.Millisecond)
		}
		if time.Now().Before(deadline) {
			continue
		}
		if deadline.IsZero() {
			if signalGroup(state.PGID, syscall.SIGTERM) == nil {
				deadline = time.Now().Add(grace)
			}
		} else {
			_ = signalGroup(state.PGID, syscall.SIGKILL)
		}
	}
}

// lockRun holds the run directory across launch and shim execution, or
// exclusively during recovery. No separate durable lock file is needed.
func lockRun(dir string) (*os.File, error) {
	f, err := os.Open(dir)
	if err != nil {
		return nil, err
	}
	if err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		f.Close()
		return nil, err
	}
	return f, nil
}

// A negative match permits recovery only when inspection succeeded. An
// inspection error permits neither persisting lost nor signalling the group.
type processTable struct {
	procDir, psPath string
}

var hostProcesses = processTable{procDir: "/proc", psPath: "/bin/ps"}

// A process can disappear between any two queries. Only per-PID lookups
// translate ENOENT or ESRCH to absence, never listing /proc or starting ps.
func pidQueryError(err error) error {
	if errors.Is(err, os.ErrNotExist) || errors.Is(err, syscall.ESRCH) {
		return nil
	}
	return err
}

// A silent ps exit 1 is ambiguous. Confirm that the PID disappeared
// independently, and never apply this exception to whole-group listings.
func psPIDQueryError(pid int, stdout []byte, err error) error {
	var exit *exec.ExitError
	if errors.As(err, &exit) && exit.ExitCode() == 1 && len(stdout) == 0 && len(exit.Stderr) == 0 &&
		errors.Is(syscall.Kill(pid, 0), syscall.ESRCH) {
		return nil
	}
	return err
}

// Old shims do not hold the run lock. Check both their session and the
// final argument that Dispatch supplied, including the absolute run path.
func (p processTable) liveShim(dir string, pid int) (bool, error) {
	if pid <= 0 {
		return false, nil
	}
	sid, err := unix.Getsid(pid)
	if err != nil || sid != pid {
		return false, pidQueryError(err)
	}
	if runtime.GOOS == "linux" {
		args, err := os.ReadFile(filepath.Join(p.procDir, strconv.Itoa(pid), "cmdline"))
		if err != nil {
			return false, pidQueryError(err)
		}
		return bytes.HasSuffix(args, []byte("\x00"+dir+"\x00")), nil
	}
	args, err := exec.Command(p.psPath, "-ww", "-p", strconv.Itoa(pid), "-o", "command=").Output()
	if err != nil {
		return false, psPIDQueryError(pid, args, err)
	}
	return strings.HasSuffix(strings.TrimSuffix(string(args), "\n"), " "+dir), nil
}

// Dispatch creates a fresh session and the shim creates a different
// process group within it. The session ID survives the death of the shim.
func inWorkloadGroup(state RunStateFile, pid int) (bool, error) {
	if pid <= 0 || state.PID <= 0 || state.PID != state.PGID || state.ShimPID <= 0 || state.ShimPID == state.PGID {
		return false, nil
	}
	pgid, err := syscall.Getpgid(pid)
	if err != nil || pgid != state.PGID {
		return false, pidQueryError(err)
	}
	sid, err := unix.Getsid(pid)
	return err == nil && sid == state.ShimPID, pidQueryError(err)
}

// An orphaned group keeps the session created by the original shim. If
// that session leader still exists, its arguments must identify this run:
// even a matching pair of numeric session and group IDs can be reused.
func (p processTable) verifiedSession(dir string, state RunStateFile) (bool, error) {
	if state.ShimPID <= 0 {
		return false, nil
	}
	present, err := processExists(state.ShimPID)
	if err != nil {
		return false, err
	}
	if !present {
		return true, nil
	}
	if live, err := p.liveShim(dir, state.ShimPID); err != nil || live {
		return live, err
	}
	// The shim may have disappeared during inspection, or be an
	// unreaped zombie with no command line. Its group can still be live.
	status, err := p.status(state.ShimPID)
	return err == nil && (status == 0 || status == 'Z'), err
}

func (p processTable) status(pid int) (byte, error) {
	if pid <= 0 {
		return 0, nil
	}
	number := strconv.Itoa(pid)
	if runtime.GOOS == "linux" {
		data, err := os.ReadFile(filepath.Join(p.procDir, number, "stat"))
		if err != nil {
			return 0, pidQueryError(err)
		}
		// The command in parentheses can itself contain spaces and ')'.
		end := bytes.LastIndexByte(data, ')')
		if end >= 0 && end+2 < len(data) {
			return data[end+2], nil
		}
		return 0, io.ErrUnexpectedEOF
	}
	data, err := exec.Command(p.psPath, "-p", number, "-o", "stat=").Output()
	if err != nil {
		return 0, psPIDQueryError(pid, data, err)
	}
	if status := bytes.TrimSpace(data); len(status) > 0 {
		return status[0], nil
	}
	return 0, io.ErrUnexpectedEOF
}

func (p processTable) liveMember(state RunStateFile, pid int) (bool, error) {
	if member, err := inWorkloadGroup(state, pid); err != nil || !member {
		return false, err
	}
	status, err := p.status(pid)
	return status != 0 && status != 'Z' && status != 'X', err
}

func (p processTable) liveLeader(dir string, state RunStateFile) (bool, error) {
	if verified, err := p.verifiedSession(dir, state); err != nil || !verified {
		return false, err
	}
	return p.liveMember(state, state.PID)
}

func (p processTable) liveWorkloadGroup(dir string, state RunStateFile) (bool, error) {
	if state.PGID <= 0 {
		return false, nil
	}
	if verified, err := p.verifiedSession(dir, state); err != nil || !verified {
		return false, err
	}
	if live, err := p.liveMember(state, state.PID); err != nil || live {
		return live, err
	}
	return p.liveDescendants(state)
}

func (p processTable) liveDescendants(state RunStateFile) (bool, error) {
	if present, err := processExists(-state.PGID); err != nil || !present {
		return false, err
	}
	// Dispatch creates a new session. Direct RunShim callers may already
	// belong to a session, so verify against the actual SID in the shim.
	if state.ShimPID == os.Getpid() {
		sid, err := unix.Getsid(0)
		if err != nil {
			return false, err
		}
		state.ShimPID = sid
	}
	// The leader may have exited before an ignoring descendant. Check a
	// remaining member before escalation instead of trusting kill(-pgid, 0).
	if runtime.GOOS == "linux" {
		entries, err := os.ReadDir(p.procDir)
		if err != nil {
			return false, err
		}
		for _, entry := range entries {
			pid, err := strconv.Atoi(entry.Name())
			if err != nil || pid == state.PID {
				continue
			}
			if live, err := p.liveMember(state, pid); err != nil || live {
				return live, err
			}
		}
		return false, nil
	}
	data, err := exec.Command(p.psPath, "-axo", "pid=,pgid=,stat=").Output()
	if err != nil {
		return false, err
	}
	for line := range strings.SplitSeq(string(data), "\n") {
		fields := strings.Fields(line)
		if len(fields) != 3 || fields[1] != strconv.Itoa(state.PGID) || fields[2][0] == 'Z' || fields[2][0] == 'X' {
			continue
		}
		pid, err := strconv.Atoi(fields[0])
		if err != nil {
			return false, err
		}
		if pid != state.PID {
			if member, err := inWorkloadGroup(state, pid); err != nil || member {
				return member, err
			}
		}
	}
	return false, nil
}

func signalGroup(pgid int, signal syscall.Signal) error {
	if pgid <= 0 {
		return fmt.Errorf("invalid workload process group %d", pgid)
	}
	err := syscall.Kill(-pgid, signal)
	if errors.Is(err, syscall.ESRCH) {
		return nil
	}
	return err
}

func signalName(signal syscall.Signal) string {
	names := map[syscall.Signal]string{
		syscall.SIGHUP: "SIGHUP", syscall.SIGINT: "SIGINT", syscall.SIGQUIT: "SIGQUIT",
		syscall.SIGILL: "SIGILL", syscall.SIGTRAP: "SIGTRAP", syscall.SIGABRT: "SIGABRT",
		syscall.SIGBUS: "SIGBUS", syscall.SIGFPE: "SIGFPE", syscall.SIGKILL: "SIGKILL",
		syscall.SIGSEGV: "SIGSEGV", syscall.SIGPIPE: "SIGPIPE", syscall.SIGALRM: "SIGALRM",
		syscall.SIGTERM: "SIGTERM", syscall.SIGUSR1: "SIGUSR1", syscall.SIGUSR2: "SIGUSR2",
		syscall.SIGXCPU: "SIGXCPU", syscall.SIGXFSZ: "SIGXFSZ",
	}
	if name, ok := names[signal]; ok {
		return name
	}
	return fmt.Sprintf("SIG%d", signal)
}
