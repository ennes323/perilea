package worker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"maps"
	"math"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"golang.org/x/sync/errgroup"
	"golang.org/x/sync/singleflight"

	"github.com/ennes323/perilea/internal/domain"
	"github.com/ennes323/perilea/internal/syncer"
	"github.com/ennes323/perilea/internal/transport"
)

type Config struct {
	WorkRoot         string
	Version          string
	ShimBinary       string
	ShimArgs         []string
	Prober           SystemProber
	WeightRetryBytes int64 // Logical byte limit for private weight staging. Nonpositive selects half the available space.
}

type cancelEscalation struct {
	mu       sync.Mutex
	deadline time.Time
	reset    chan struct{}
	done     chan struct{}
	state    RunStateFile
	err      error
}

func (e *cancelEscalation) currentDeadline() time.Time {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.deadline
}

func (e *cancelEscalation) shorten(deadline time.Time) {
	e.mu.Lock()
	changed := deadline.Before(e.deadline)
	if changed {
		e.deadline = deadline
	}
	e.mu.Unlock()
	if changed {
		select {
		case e.reset <- struct{}{}:
		default:
		}
	}
}

type cachedRunOutputs struct {
	RunID       string                         `json:"run_id"`
	ResultFiles []string                       `json:"result_files"`
	Artifacts   []transport.DiscoveredArtifact `json:"artifacts"`
	Warning     string                         `json:"warning,omitempty"`
	Version     int                            `json:"version"`
}

type outputScanJob struct {
	identity os.FileInfo
	dir      string
	done     chan struct{}
	result   cachedRunOutputs
	ok       bool
	pruning  bool
}

type Worker struct {
	root, runsDir, instanceID string
	version                   string
	shimBinary                string
	shimArgs                  []string
	prober                    SystemProber
	trees                     *syncer.TreeCache
	blobs                     *syncer.BlobCache
	envs                      *syncer.EnvCache
	datasets                  *syncer.DatasetCache
	locksMu                   sync.Mutex
	runLocks                  map[string]*runMutex
	outputCache               runCache[outputSummary]
	logTails                  runCache[cachedLogTail]
	terminals                 runCache[terminalSummary]
	refVerify                 singleflight.Group
	weightChecks              weightCheckCache
	verifySlots               chan struct{}

	// datasetDeleteMu serializes deletions. datasetUseMu guards the two maps below, which fence a
	// deletion against verification start and run publication without blocking dispatch on disk I/O.
	datasetDeleteMu   sync.Mutex
	datasetUseMu      sync.Mutex
	preparingDatasets map[transport.DatasetRef]int
	deletingDatasets  map[transport.DatasetRef]bool

	lifeCtx    context.Context
	lifeCancel context.CancelFunc
	stopMu     sync.Mutex // Orders goTracked against Shutdown.
	cancelWG   sync.WaitGroup

	cancelsMu sync.Mutex
	cancels   map[string]*cancelEscalation

	scansMu     sync.Mutex
	scans       map[string]*outputScanJob
	scanQueue   []string
	scanReady   *sync.Cond
	scanOutputs func(context.Context, string) (cachedRunOutputs, bool)

	jobsMu      sync.Mutex
	envJobs     map[string]transport.EnvStatus
	datasetJobs map[transport.DatasetRef]transport.DatasetStatus

	toolsMu        sync.Mutex
	tools          transport.WorkerToolsInfo
	toolsCheckedAt time.Time

	mu     sync.Mutex
	lock   *os.File
	server *transport.UnixServer
}

var _ transport.WorkerHandler = (*Worker)(nil)

func defaultWeightRetryBytes(root string) int64 {
	var fs syscall.Statfs_t
	if syscall.Statfs(root, &fs) != nil || fs.Bsize <= 0 {
		return 64 << 30
	}
	return weightRetryBudget(uint64(fs.Bavail), uint64(fs.Bsize))
}

func weightRetryBudget(blocks, size uint64) int64 {
	if blocks > 0 && size > 0 {
		if blocks > math.MaxUint64/size {
			return math.MaxInt64
		}
		if half := blocks * size / 2; half > 0 {
			return int64(half)
		}
	}
	return 64 << 30
}

func New(cfg Config) (*Worker, error) {
	if cfg.WorkRoot == "" {
		return nil, fmt.Errorf("%w: empty worker root", domain.ErrInvalidArgument)
	}
	root, err := filepath.Abs(cfg.WorkRoot)
	if err != nil {
		return nil, err
	}
	if cfg.ShimBinary == "" {
		cfg.ShimBinary, err = os.Executable()
		if err != nil {
			return nil, err
		}
		cfg.ShimArgs = []string{"shim", "--run-dir"}
	}
	if cfg.Prober == nil {
		cfg.Prober = &systemProber{workRoot: root}
	}
	if err := transport.EnsureServiceRoot(root); err != nil {
		return nil, err
	}
	lock, err := os.OpenFile(filepath.Join(root, "worker.lock"), os.O_CREATE|os.O_RDWR|syscall.O_NOFOLLOW, 0o600)
	if err != nil {
		return nil, err
	}
	if err := syscall.Flock(int(lock.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		lock.Close()
		if errors.Is(err, syscall.EWOULDBLOCK) {
			return nil, fmt.Errorf("%w: worker root already locked: %s", domain.ErrConflict, root)
		}
		return nil, err
	}
	if err := lock.Chmod(0600); err != nil {
		lock.Close()
		return nil, err
	}
	pidPath := filepath.Join(root, "worker.pid")
	pid, err := os.OpenFile(pidPath, os.O_CREATE|os.O_WRONLY|os.O_TRUNC|syscall.O_NOFOLLOW|syscall.O_NONBLOCK, 0600)
	if err == nil {
		if err = pid.Chmod(0600); err == nil {
			_, err = pid.WriteString(strconv.Itoa(os.Getpid()) + "\n")
		}
		err = errors.Join(err, pid.Close())
	}
	if err != nil {
		lock.Close()
		return nil, fmt.Errorf("write worker PID file: %w", err)
	}
	ready := false
	defer func() {
		if !ready {
			os.Remove(pidPath)
			lock.Close()
		}
	}()
	runsDir := filepath.Join(root, "runs")
	treeDir := filepath.Join(root, "cache", "trees")
	blobDir := filepath.Join(root, "cache", "blobs")
	envDir := filepath.Join(root, "cache", "envs")
	datasetDir := filepath.Join(root, "cache", "datasets")
	for _, dir := range []string{runsDir, treeDir, blobDir, envDir, datasetDir} {
		if err := os.MkdirAll(dir, 0o700); err != nil {
			return nil, err
		}
	}
	// The root lease excludes other Workers. Finish before admitting new
	// writers, and respect independent cache and surviving process leases.
	cleanCrashStaging(runsDir, treeDir, blobDir, envDir, datasetDir)
	// Keep scratch outside runs: ".weight-retry" is a valid published run ID.
	retryRoot := filepath.Join(root, ".weight-retry")
	if err := os.RemoveAll(retryRoot); err != nil {
		return nil, err
	}
	if cfg.WeightRetryBytes <= 0 {
		cfg.WeightRetryBytes = defaultWeightRetryBytes(root)
	}
	lifeCtx, lifeCancel := context.WithCancel(context.Background())
	w := &Worker{
		root: root, runsDir: runsDir, instanceID: domain.NewULID(),
		version: cfg.Version, shimBinary: cfg.ShimBinary, shimArgs: slices.Clone(cfg.ShimArgs), prober: cfg.Prober,
		trees: syncer.NewTreeCache(treeDir), blobs: syncer.NewBlobCache(blobDir), lock: lock,
		envs: syncer.NewEnvCache(envDir), datasets: syncer.NewDatasetCache(datasetDir),
		lifeCtx: lifeCtx, lifeCancel: lifeCancel, verifySlots: make(chan struct{}, 8),
		weightChecks:      weightCheckCache{root: retryRoot, limit: cfg.WeightRetryBytes, admission: make(chan struct{}, 4)},
		runLocks:          make(map[string]*runMutex),
		cancels:           make(map[string]*cancelEscalation),
		scans:             make(map[string]*outputScanJob),
		scanOutputs:       scanRunOutputsSync,
		envJobs:           make(map[string]transport.EnvStatus),
		datasetJobs:       make(map[transport.DatasetRef]transport.DatasetStatus),
		preparingDatasets: make(map[transport.DatasetRef]int),
		deletingDatasets:  make(map[transport.DatasetRef]bool),
	}
	w.tools.UVVersion, w.tools.RsyncVersion = syncer.ToolVersions(lifeCtx)
	w.toolsCheckedAt = time.Now()
	w.scanReady = sync.NewCond(&w.scansMu)
	for range min(4, runtime.NumCPU()) {
		w.goTracked(w.consumeOutputScans)
	}
	ready = true
	return w, nil
}

func (w *Worker) SocketPath() string { return transport.WorkerSocketPath(w.root) }
func (w *Worker) InstanceID() string { return w.instanceID }

// Health needs only immutable configuration, even while a probe is blocked.
func (w *Worker) Health(context.Context) (transport.WorkerHealthResponse, error) {
	return transport.WorkerHealthResponse{Status: "ok", Version: w.version}, nil
}

func (w *Worker) Start(ctx context.Context) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.lock == nil {
		return os.ErrClosed
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if w.server != nil {
		return nil
	}
	server, err := transport.NewUnixServer(w.SocketPath(), transport.NewWorkerHTTPHandler(w))
	if err != nil {
		return err
	}
	w.server = server
	slog.Info("worker started", "instance_id", w.instanceID, "version", w.version, "socket", w.SocketPath())
	return nil
}

func (w *Worker) Serve() error {
	w.mu.Lock()
	server := w.server
	w.mu.Unlock()
	if server == nil {
		return fmt.Errorf("worker server is not started")
	}
	return server.Serve()
}

func (w *Worker) Shutdown(ctx context.Context) error {
	w.mu.Lock()
	if w.lock == nil {
		w.mu.Unlock()
		return nil
	}
	server := w.server
	lock := w.lock
	w.server = nil
	w.lock = nil
	w.mu.Unlock()

	w.stopMu.Lock()
	w.scansMu.Lock()
	w.lifeCancel()
	w.stopMu.Unlock()
	w.weightChecks.clear()
	for _, id := range w.scanQueue {
		close(w.scans[id].done)
		delete(w.scans, id)
	}
	w.scanQueue = nil
	w.scanReady.Broadcast()
	w.scansMu.Unlock()

	var err error
	if server != nil {
		err = server.Shutdown(ctx)
	}
	done := make(chan struct{})
	go func() {
		w.cancelWG.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-ctx.Done():
		err = errors.Join(err, ctx.Err())
	}
	if removeErr := os.Remove(filepath.Join(w.root, "worker.pid")); removeErr != nil && !errors.Is(removeErr, os.ErrNotExist) {
		err = errors.Join(err, removeErr)
	}
	err = errors.Join(err, lock.Close())
	if server != nil {
		slog.Info("worker stopped", "instance_id", w.instanceID, "socket", w.SocketPath(), "error", err)
	}
	return err
}

func (w *Worker) Close() error {
	return w.Shutdown(context.Background())
}

// goTracked runs fn in a goroutine that Shutdown waits for. It reports false after Shutdown started.
func (w *Worker) goTracked(fn func()) bool {
	w.stopMu.Lock()
	defer w.stopMu.Unlock()
	if w.lifeCtx.Err() != nil {
		return false
	}
	w.cancelWG.Go(fn)
	return true
}

// Count holders and waiters, including callers between lookup and Lock.
// An idle ID has no mutex to retain or evict during later probes.
type runMutex struct {
	sync.Mutex
	refs int
}

func (w *Worker) retainRunMutex(id string) *runMutex {
	w.locksMu.Lock()
	defer w.locksMu.Unlock()
	m := w.runLocks[id]
	if m == nil {
		m = &runMutex{}
		w.runLocks[id] = m
	}
	m.refs++
	return m
}

func (w *Worker) releaseRunMutex(id string) {
	w.locksMu.Lock()
	defer w.locksMu.Unlock()
	m := w.runLocks[id]
	m.refs--
	if m.refs == 0 {
		delete(w.runLocks, id)
	}
}

func validRunID(id string) bool {
	return id != "" && id != "." && !strings.Contains(id, "..") &&
		!strings.ContainsAny(id, "/\\\x00") && !strings.HasPrefix(id, ".run-")
}

func (w *Worker) runDir(id string) (string, error) {
	if !validRunID(id) {
		return "", fmt.Errorf("%w: invalid run ID %q", domain.ErrInvalidArgument, id)
	}
	dir := filepath.Join(w.runsDir, id)
	info, err := os.Lstat(dir)
	if err == nil && !info.IsDir() {
		return "", fmt.Errorf("%w: run path is not a directory: %q", domain.ErrInvalidArgument, id)
	}
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return "", err
	}
	return dir, nil
}

func (w *Worker) runIDs() ([]string, error) {
	entries, err := os.ReadDir(w.runsDir)
	if err != nil {
		return nil, err
	}
	var ids []string
	for _, entry := range entries {
		if entry.IsDir() && validRunID(entry.Name()) {
			ids = append(ids, entry.Name())
		}
	}
	return ids, nil
}

func readRun(dir, id string) (RunStateFile, *RunExitFile, error) {
	root, err := os.OpenRoot(dir)
	if errors.Is(err, os.ErrNotExist) {
		return initialRunState(id), nil, fmt.Errorf("%w: run %q", domain.ErrNotFound, id)
	}
	if err != nil {
		return initialRunState(id), nil, err
	}
	defer root.Close()
	return readRunIn(root, id)
}

func initialRunState(id string) RunStateFile {
	return RunStateFile{RunID: id, Status: domain.RunStatusPreparing, StateSeq: 1}
}

// readRunIn is readRun for a caller that already holds the run directory.
func readRunIn(root *os.Root, id string) (RunStateFile, *RunExitFile, error) {
	state, exit, err := readRunRecords(root, id)
	if err != nil || state.Status.IsTerminal() {
		return state, exit, err
	}
	return resolveLiveRun(root, state, exit)
}

// The on-disk state must itself be terminal before Probe may memoize it.
// An exit alone still depends on cancellation markers and shim publication.
func readRunRecords(root *os.Root, id string) (RunStateFile, *RunExitFile, error) {
	state := initialRunState(id)
	stateErr := readJSONIn(root, stateFile, &state)
	if stateErr != nil && !errors.Is(stateErr, os.ErrNotExist) {
		return state, nil, stateErr
	}
	var exit RunExitFile
	exitErr := readJSONIn(root, exitFile, &exit)
	if exitErr != nil && !errors.Is(exitErr, os.ErrNotExist) {
		return state, nil, exitErr
	}
	if stateErr != nil && exitErr != nil {
		if _, err := root.Lstat(specFile); errors.Is(err, os.ErrNotExist) {
			return state, nil, fmt.Errorf("%w: run %q", domain.ErrNotFound, id)
		} else if err != nil {
			return state, nil, err
		}
	}
	if exitErr == nil {
		return state, &exit, nil
	}
	return state, nil, nil
}

func resolveLiveRun(root *os.Root, state RunStateFile, exit *RunExitFile) (RunStateFile, *RunExitFile, error) {
	var endedAt time.Time
	if exit != nil {
		endedAt = exit.EndedAt
	}
	// Use the same cancellation cutoff as the shim when exit.json appears before state.json.
	marked, err := cancelRequestedBefore(root.Name(), endedAt)
	if err != nil {
		return state, nil, err
	}
	state.CancelRequested = state.CancelRequested || marked
	if exit != nil {
		// A shim can publish its exit record after this read of the running state.
		if state.PID == 0 {
			var latest RunStateFile
			if err := readJSONIn(root, stateFile, &latest); err == nil {
				state = latest
				state.CancelRequested = state.CancelRequested || marked
			} else if !errors.Is(err, os.ErrNotExist) {
				return state, nil, err
			}
		}
		if !state.Status.IsTerminal() {
			state.Status, state.StateSeq = exit.status(state.CancelRequested), 3
			state.FailureReason = exit.FailureReason
		}
		return state, exit, nil
	}
	return state, nil, nil
}

var treeHash = regexp.MustCompile(`^(?:[0-9a-f]{40}|[0-9a-f]{64})$`)

const (
	firstPoll    = time.Millisecond
	pollInterval = 20 * time.Millisecond
	shimWait     = 2 * time.Second
)

// nextPoll backs off 1, 2, 4, 8 ms and then holds pollInterval.
func nextPoll(delay time.Duration) time.Duration {
	if delay >= 8*time.Millisecond {
		return pollInterval
	}
	return 2 * delay
}

func validateOutputRelPath(p string) error {
	return transport.ValidateOutputPath(p)
}

func (w *Worker) Dispatch(ctx context.Context, req transport.DispatchRequest) (response transport.DispatchResponse, err error) {
	spec := req.Spec
	dir, err := w.runDir(spec.RunID)
	if err != nil {
		return transport.DispatchResponse{}, err
	}
	if !treeHash.MatchString(spec.CodeTreeHash) || len(spec.Command) == 0 || spec.Command[0] == "" {
		return transport.DispatchResponse{}, fmt.Errorf("%w: dispatch requires a tree hash and executable", domain.ErrInvalidArgument)
	}
	for _, rel := range spec.ResultFiles {
		if err := validateOutputRelPath(rel); err != nil {
			return transport.DispatchResponse{}, err
		}
	}
	for _, art := range spec.Artifacts {
		if err := domain.ValidateArtifactName(art.Name); err != nil {
			return transport.DispatchResponse{}, err
		}
		if err := validateOutputRelPath(art.Path); err != nil {
			return transport.DispatchResponse{}, err
		}
	}
	runLock := w.retainRunMutex(spec.RunID)
	defer w.releaseRunMutex(spec.RunID)
	runLock.Lock()
	defer runLock.Unlock()

	var preflight json.RawMessage
	defer func() {
		if err == nil && len(preflight) > 0 {
			// EnvCache.Ready accepts only a JSON object, so a decode error leaves the optional field empty.
			_ = domain.UnmarshalJSONNumbers(preflight, &response.EnvPreflight)
		}
	}()

	state, err := currentRunState(dir, spec.RunID)
	if err == nil {
		// A Hub that lost the first reply still needs the preflight of the run's environment.
		if root, openErr := os.OpenRoot(dir); openErr == nil {
			defer root.Close()
			var disk RunDiskSpec
			if readJSONIn(root, specFile, &disk) == nil && disk.Spec.RunID == spec.RunID && disk.Spec.EnvHash != "" {
				_, preflight, _ = w.envs.Ready(disk.Spec.EnvHash)
			}
		}
		return w.dispatchResponse(state, true), nil
	}
	if !errors.Is(err, domain.ErrNotFound) {
		return transport.DispatchResponse{}, err
	}

	// A detached single-weight refusal is final for this retry. Avoid
	// rebuilding the work tree and syncing control files just to report it.
	if err := w.weightChecks.retryError(spec.RunID, spec.BaseWeights); err != nil {
		return transport.DispatchResponse{}, err
	}
	var lease *os.File
	preflight, lease, err = w.prepareRun(ctx, dir, spec, state)
	if isPublished(err) {
		// Launch once from the visible directory. A retry observes that run.
		defer func(syncErr error) { err = errors.Join(err, syncErr) }(err)
	} else if err != nil {
		if lease != nil {
			_ = lease.Close()
		}
		return transport.DispatchResponse{}, err
	}
	// Keep the staging lease across publication and launch so there is no
	// unlocked gap and no second flock that can contend with a concurrent
	// fork's pre-exec descriptor copy. The shim never reads stdin and the
	// workload gets /dev/null. The kernel releases the lock when the last
	// copy of this descriptor closes.
	defer func() {
		if lease != nil {
			_ = lease.Close()
		}
	}()
	cmd := exec.Command(w.shimBinary, append(slices.Clone(w.shimArgs), dir)...)
	cmd.Stdin = lease
	cmd.SysProcAttr = &syscall.SysProcAttr{Setsid: true}
	err = cmd.Start()
	if err == nil {
		_ = lease.Close()
		lease = nil
		done := make(chan error, 1)
		// The reaper stays outside cancelWG: Shutdown must not wait for a detached shim.
		go func() {
			done <- cmd.Wait()
			if _, err := os.Lstat(filepath.Join(dir, exitFile)); err == nil {
				w.startOutputScan(spec.RunID, dir)
			}
		}()
		return w.awaitShim(ctx, dir, state, done)
	}

	return w.shimLaunchFailed(dir, state, err)
}

func (w *Worker) prepareRun(ctx context.Context, dir string, spec transport.RunSpec, state RunStateFile) (preflight json.RawMessage, lease *os.File, err error) {
	if spec.EnvHash != "" && spec.VenvPath != "" {
		return nil, nil, fmt.Errorf("%w: EnvHash and VenvPath are mutually exclusive", domain.ErrInvalidArgument)
	}
	for _, ref := range spec.DatasetRefs {
		if _, exists := spec.DataDirs[ref.Name]; exists {
			return nil, nil, fmt.Errorf("%w: dataset %q appears in both DataDirs and DatasetRefs", domain.ErrInvalidArgument, ref.Name)
		}
	}
	for alias, ref := range spec.RefBlobs {
		if _, exists := spec.Refs[alias]; exists {
			return nil, nil, fmt.Errorf("%w: alias %q appears in both Refs and RefBlobs", domain.ErrInvalidArgument, alias)
		}
		if !validRefComponent(alias) || !validRefComponent(ref.Name) {
			return nil, nil, fmt.Errorf("%w: invalid reference alias or filename %q/%q", domain.ErrInvalidArgument, alias, ref.Name)
		}
	}

	effective := spec
	if spec.EnvHash != "" {
		path, probe, ready := w.envs.Ready(spec.EnvHash)
		if !ready {
			return nil, nil, fmt.Errorf("%w: env %s is not ready", domain.ErrNotFound, spec.EnvHash)
		}
		effective.VenvPath, preflight = path, probe
	}
	if len(spec.DatasetRefs) > 0 {
		// The reservation lasts until the run directory is published, where DeleteDataset finds it.
		release, err := w.reserveDatasets(spec.DatasetRefs)
		if err != nil {
			return nil, nil, err
		}
		defer release()
		effective.DataDirs = make(map[string]string, len(spec.DataDirs)+len(spec.DatasetRefs))
		maps.Copy(effective.DataDirs, spec.DataDirs)
		for _, ref := range spec.DatasetRefs {
			path, ready := w.datasets.Ready(ref.Name, ref.ManifestHash)
			if !ready {
				return nil, nil, fmt.Errorf("%w: dataset %s@%s is not ready", domain.ErrNotFound, ref.Name, ref.ManifestHash)
			}
			effective.DataDirs[ref.Name] = path
		}
	}
	if len(spec.RefBlobs) > 0 {
		effective.Refs = make(map[string]string, len(spec.Refs)+len(spec.RefBlobs))
		maps.Copy(effective.Refs, spec.Refs)
		for alias, ref := range spec.RefBlobs {
			effective.Refs[alias] = filepath.Join(dir, "refs", alias, ref.Name)
		}
	}

	disk := RunDiskSpec{
		Spec: spec, WorkDir: filepath.Join(dir, "work"), OutDir: filepath.Join(dir, "out"),
		WeightsDir: filepath.Join(dir, "weights"), LogPath: filepath.Join(dir, logFile),
	}
	argv, overlay, err := executionOverlay(effective, disk.OutDir, disk.WeightsDir, inheritedEnv(os.Environ()))
	if err != nil {
		return nil, nil, err
	}
	disk.Argv, disk.EnvOverlay = argv, overlay

	staging, err := os.MkdirTemp(w.runsDir, ".run-")
	if err != nil {
		return nil, nil, err
	}
	defer removeStaging(staging)
	stageLease, err := lockRun(staging)
	if err != nil {
		return nil, nil, err
	}
	defer func() {
		if lease == nil {
			_ = stageLease.Close()
		}
	}()
	// Every task writes its own part of staging. Wait ends them all before staging is removed.
	group, groupCtx := errgroup.WithContext(ctx)
	group.SetLimit(8)
	for alias, ref := range spec.RefBlobs {
		group.Go(func() error {
			source, err := w.verifiedBlob(groupCtx, ref.SHA256)
			if errors.Is(err, domain.ErrNotFound) {
				return fmt.Errorf("%w: reference %q blob %s", domain.ErrNotFound, alias, ref.SHA256)
			}
			if err != nil {
				return err
			}
			refDir := filepath.Join(staging, "refs", alias)
			if err := os.MkdirAll(refDir, 0o700); err != nil {
				return err
			}
			return syncer.LinkRefBlob(source, filepath.Join(refDir, ref.Name))
		})
	}
	group.Go(func() error {
		return w.trees.MaterializeWorkdir(groupCtx, spec.CodeTreeHash, filepath.Join(staging, "work"))
	})
	group.Go(func() error {
		weightsDir := filepath.Join(staging, "weights")
		if len(spec.BaseWeights) == 0 {
			return os.Mkdir(weightsDir, 0o700)
		}
		weights := make([]syncer.WeightRef, 0, len(spec.BaseWeights))
		var hashes []string
		seen := make(map[string]bool)
		for _, ref := range spec.BaseWeights {
			if !seen[ref.SHA256] {
				seen[ref.SHA256] = true
				hashes = append(hashes, ref.SHA256)
			}
			weights = append(weights, syncer.WeightRef{Name: ref.Name, SHA256: ref.SHA256})
		}
		// Earlier digests must remain isolated while later checks run.
		var verify func(string) (syncer.VerifiedBlob, error)
		if len(hashes) == 1 {
			verify = w.hashBlob
		}
		return syncer.PrepareWeightsDirWith(groupCtx, weights, weightsDir, func(ctx context.Context, hash string) (syncer.VerifiedBlob, error) {
			return w.resolveWeight(ctx, pendingWeight{spec.RunID, hash}, hashes, verify)
		})
	})
	// Staging is unpublished, so the control files need no temporary names of their own.
	group.Go(func() error {
		path := filepath.Join(staging, specFile)
		if err := writeJSON(path, disk); err != nil {
			return err
		}
		// Measure the exact encoder output, including escapes, overlay and newline.
		info, err := os.Stat(path)
		if err != nil {
			return err
		}
		if info.Size() > maxControlFileBytes {
			return fmt.Errorf("%w: %s exceeds %d bytes", domain.ErrInvalidArgument, specFile, maxControlFileBytes)
		}
		return nil
	})
	group.Go(func() error { return writeJSON(filepath.Join(staging, stateFile), state) })
	if err := group.Wait(); err != nil {
		return nil, nil, err
	}
	if err := os.Mkdir(filepath.Join(staging, "out"), 0o700); err != nil {
		return nil, nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}
	// The files were individually synced. Order their directory entries
	// before the rename and the runs directory entry after it.
	if err := syncControlDir(filepath.Join(staging, specFile)); err != nil {
		return nil, nil, err
	}
	if err := os.Rename(staging, dir); err != nil {
		return nil, nil, err
	}
	// The published links now own the verified bytes. Wake the next run.
	w.weightChecks.dropRun(spec.RunID)
	return preflight, stageLease, syncPublished(dir)
}

// reserveDatasets keeps DeleteDataset away from the generations until the caller releases them.
func (w *Worker) reserveDatasets(refs []transport.DatasetRef) (func(), error) {
	w.datasetUseMu.Lock()
	defer w.datasetUseMu.Unlock()
	for _, ref := range refs {
		if w.deletingDatasets[ref] {
			return nil, fmt.Errorf("%w: dataset %s@%s is not ready: it is being deleted", domain.ErrNotFound, ref.Name, ref.ManifestHash)
		}
	}
	for _, ref := range refs {
		w.preparingDatasets[ref]++
	}
	return func() {
		w.datasetUseMu.Lock()
		defer w.datasetUseMu.Unlock()
		for _, ref := range refs {
			if w.preparingDatasets[ref]--; w.preparingDatasets[ref] == 0 {
				delete(w.preparingDatasets, ref)
			}
		}
	}, nil
}

type pendingWeight struct{ runID, hash string }

type weightCheck struct {
	size   int64 // materialized bytes, guarded by weightCheckCache.mu
	done   chan struct{}
	hashes []string
	blob   syncer.VerifiedBlob
	err    error
}

const (
	weightHashTimeout = 30 * time.Minute
	weightIdleTTL     = 2 * weightHashTimeout
)

// A retry can spend several RPCs making progress through different weights.
// Refresh the whole run together, including its earlier completed checks.
type weightCheckCache struct {
	root        string
	limit, used int64
	admission   chan struct{}
	mu          sync.Mutex
	runs        map[string]*runWeightChecks
	waiters     []*weightWaiter
}

type weightWaiter struct {
	runID string
	bytes int64
	ready chan struct{}
	err   error
}

type runWeightChecks struct {
	reserved, materialized int64
	waiter                 *weightWaiter
	staged                 bool
	checks                 map[string]*weightCheck
	timer                  *time.Timer
}

func (c *weightCheckCache) acquire(key pendingWeight) (*weightCheck, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.runs == nil {
		c.runs = make(map[string]*runWeightChecks)
	}
	run := c.runs[key.runID]
	if run == nil {
		run = &runWeightChecks{checks: make(map[string]*weightCheck)}
		c.runs[key.runID] = run
	}
	// An already fired callback can be waiting for mu. Only the current
	// timer may retire this run, even if the run ID has since been reused.
	if run.timer == nil || !run.timer.Stop() {
		var timer *time.Timer
		timer = time.AfterFunc(weightIdleTTL, func() {
			c.mu.Lock()
			defer c.mu.Unlock()
			if c.runs[key.runID] == run && run.timer == timer {
				c.dropLocked(key.runID)
			}
		})
		run.timer = timer
	} else {
		run.timer.Reset(weightIdleTTL)
	}
	if check := run.checks[key.hash]; check != nil {
		return check, true
	}
	check := &weightCheck{done: make(chan struct{})}
	run.checks[key.hash] = check
	return check, false
}

var errWeightRetryExceedsLimit = fmt.Errorf("%w: private weight staging exceeds limit", domain.ErrPrecondition)

func (c *weightCheckCache) retryError(runID string, weights []transport.BlobRef) error {
	if len(weights) == 0 {
		return nil
	}
	hashes := make([]string, 0, len(weights))
	seen := make(map[string]bool, len(weights))
	for _, weight := range weights {
		if !seen[weight.SHA256] {
			seen[weight.SHA256] = true
			hashes = append(hashes, weight.SHA256)
		}
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	run := c.runs[runID]
	if run == nil {
		return nil
	}
	check := run.checks[hashes[0]]
	if check == nil {
		return nil
	}
	select {
	case <-check.done:
		if errors.Is(check.err, errWeightRetryExceedsLimit) && slices.Equal(check.hashes, hashes) {
			return check.err
		}
	default:
	}
	return nil
}

func (c *weightCheckCache) reserveRun(ctx context.Context, runID string, totalBytes int64) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	run := c.runs[runID]
	if run == nil {
		return os.ErrClosed
	}
	if run.staged { // Includes a reservation for zero-length files.
		if totalBytes > run.reserved {
			return fmt.Errorf("%w: weights exceed run reservation", domain.ErrPrecondition)
		}
		return nil
	}
	if totalBytes > c.limit {
		return fmt.Errorf("%w: requires %d bytes, limit %d bytes", errWeightRetryExceedsLimit, totalBytes, c.limit)
	}
	waiter := run.waiter
	if waiter == nil {
		if len(c.waiters) == 0 && totalBytes <= c.limit-c.used {
			return c.grantLocked(runID, run, totalBytes)
		}
		waiter = &weightWaiter{runID: runID, bytes: totalBytes, ready: make(chan struct{})}
		run.waiter = waiter
		c.waiters = append(c.waiters, waiter)
	} else if totalBytes > waiter.bytes {
		return fmt.Errorf("%w: weights exceed queued reservation", domain.ErrPrecondition)
	}

	c.mu.Unlock()
	select {
	case <-waiter.ready:
	case <-ctx.Done():
	}
	c.mu.Lock()
	if run.waiter == waiter {
		c.removeWaiterLocked(run, ctx.Err())
		c.grantWaitersLocked()
	}
	if c.runs[runID] != run {
		return os.ErrClosed
	}
	return waiter.err
}

func (c *weightCheckCache) grantLocked(id string, run *runWeightChecks, size int64) error {
	if err := os.Mkdir(c.root, 0700); err != nil && !errors.Is(err, os.ErrExist) {
		return err
	}
	if !realDirectory(c.root) {
		return fmt.Errorf("%w: invalid weight staging root", domain.ErrPrecondition)
	}
	// Never adopt a pre-existing directory, including an alias of another run.
	if err := os.Mkdir(filepath.Join(c.root, id), 0700); err != nil {
		return err
	}
	run.staged = true
	run.reserved = size
	c.used += size
	return nil
}

func (c *weightCheckCache) removeWaiterLocked(run *runWeightChecks, err error) {
	waiter := run.waiter
	i := slices.Index(c.waiters, waiter)
	c.waiters = slices.Delete(c.waiters, i, i+1)
	run.waiter = nil
	waiter.err = err
	close(waiter.ready)
}

func (c *weightCheckCache) grantWaitersLocked() {
	for len(c.waiters) > 0 {
		head := c.waiters[0]
		if head.bytes > c.limit-c.used {
			return // Smaller requests cannot bypass the head.
		}
		run := c.runs[head.runID]
		c.removeWaiterLocked(run, c.grantLocked(head.runID, run, head.bytes))
	}
}

func (c *weightCheckCache) admit(key pendingWeight, check *weightCheck, size int64) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	run := c.runs[key.runID]
	if run == nil || !run.staged || run.checks[key.hash] != check {
		return os.ErrClosed
	}
	if size > run.reserved-run.materialized {
		return fmt.Errorf("%w: weight %s exceeds run reservation", domain.ErrPrecondition, key.hash)
	}
	check.size = size
	run.materialized += size
	return nil
}

func (c *weightCheckCache) discard(key pendingWeight, check *weightCheck) {
	c.mu.Lock()
	defer c.mu.Unlock()
	run := c.runs[key.runID]
	if run != nil && run.checks[key.hash] == check {
		// A repaired blob can change the size of the entire reservation.
		if run.staged || len(run.checks) == 1 {
			c.dropLocked(key.runID)
			return
		}
		delete(run.checks, key.hash)
	}
}

func (c *weightCheckCache) dropLocked(id string) {
	if run := c.runs[id]; run != nil {
		run.timer.Stop()
		delete(c.runs, id)
		if run.waiter != nil {
			c.removeWaiterLocked(run, os.ErrClosed)
		}
		if run.staged {
			if err := os.RemoveAll(filepath.Join(c.root, id)); err != nil {
				slog.Warn("remove weight retry files", "run_id", id, "error", err)
			}
			c.used -= run.reserved
		}
		c.grantWaitersLocked()
	}
}

func (c *weightCheckCache) dropRun(id string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.dropLocked(id)
}

func (c *weightCheckCache) clear() {
	c.mu.Lock()
	defer c.mu.Unlock()
	for len(c.waiters) > 0 {
		c.removeWaiterLocked(c.runs[c.waiters[0].runID], os.ErrClosed)
	}
	for id := range c.runs {
		c.dropLocked(id)
	}
	if err := os.Remove(c.root); err != nil && !errors.Is(err, os.ErrNotExist) {
		slog.Warn("remove weight retry root", "error", err)
	}
}

// Only a fresh, single digest can return the shared inode. Hand it directly
// to the original waiter. A detached check must verify its own private bytes.
func (w *Worker) resolveWeight(ctx context.Context, key pendingWeight, hashes []string, fresh func(string) (syncer.VerifiedBlob, error)) (syncer.VerifiedBlob, error) {
	for attempt := 0; attempt < 2; attempt++ {
		if err := ctx.Err(); err != nil {
			return syncer.VerifiedBlob{}, err
		}
		if w.lifeCtx.Err() != nil {
			return syncer.VerifiedBlob{}, os.ErrClosed
		}
		check, loaded := w.weightChecks.acquire(key)
		var direct chan syncer.VerifiedBlob
		if !loaded {
			if fresh != nil {
				direct = make(chan syncer.VerifiedBlob)
			}
			if !w.goTracked(func() {
				defer close(check.done)
				if len(hashes) == 0 {
					check.hashes = []string{key.hash}
				} else {
					check.hashes = slices.Clone(hashes)
				}
				check.blob, check.err = w.checkWeight(ctx, key, check, hashes, fresh, direct)
				// A slow oversized digest set would time out on every RPC if we
				// discarded its permanent refusal along with transient errors.
				if check.err != nil && !errors.Is(check.err, errWeightRetryExceedsLimit) {
					w.weightChecks.discard(key, check)
				}
			}) {
				check.err = os.ErrClosed
				w.weightChecks.discard(key, check)
				close(check.done)
			}
		}
		var blob syncer.VerifiedBlob
		select {
		case <-ctx.Done():
			return syncer.VerifiedBlob{}, ctx.Err()
		case blob = <-direct:
			<-check.done
			w.weightChecks.discard(key, check)
		case <-check.done:
			if check.err != nil {
				return syncer.VerifiedBlob{}, check.err
			}
			blob = check.blob
			if blob.Path == "" {
				continue // another caller took the fresh result
			}
		}
		info, err := os.Lstat(blob.Path)
		if err == nil && info.Mode().IsRegular() && info.Mode().Perm() == 0444 && os.SameFile(blob.Info, info) &&
			info.Size() == blob.Info.Size() && info.ModTime().Equal(blob.Info.ModTime()) {
			return blob, nil
		}
		w.weightChecks.discard(key, check)
		if errors.Is(err, os.ErrNotExist) {
			return syncer.VerifiedBlob{}, fmt.Errorf("%w: blob %s", domain.ErrNotFound, key.hash)
		}
		if err != nil {
			return syncer.VerifiedBlob{}, err
		}
		if !loaded && info.Mode().Perm() != 0444 {
			return syncer.VerifiedBlob{}, fmt.Errorf("%w: weight blob %s did not retain mode 0444 after verification", domain.ErrPrecondition, key.hash)
		}
	}
	return syncer.VerifiedBlob{}, fmt.Errorf("%w: weight blob %s changed during verification", domain.ErrPrecondition, key.hash)
}

func (w *Worker) checkWeight(caller context.Context, key pendingWeight, check *weightCheck, hashes []string, fresh func(string) (syncer.VerifiedBlob, error), direct chan<- syncer.VerifiedBlob) (syncer.VerifiedBlob, error) {
	var total int64
	if fresh != nil {
		value, err, _ := w.refVerify.Do(key.hash, func() (any, error) { return fresh(key.hash) })
		if err != nil {
			return syncer.VerifiedBlob{}, err
		}
		select {
		case direct <- value.(syncer.VerifiedBlob):
			return syncer.VerifiedBlob{}, nil
		case <-caller.Done():
			total = value.(syncer.VerifiedBlob).Info.Size()
			// The shared hash gives no custody of these bytes. Verify the
			// private clone or copy independently before retaining it.
		}
	}

	// Wait for the entire set before taking any verification slots. Otherwise
	// queued runs can occupy the slots needed by the current reservation.
	if fresh == nil {
		var err error
		total, err = w.weightSetBytes(w.lifeCtx, key.runID, hashes)
		if err != nil {
			return syncer.VerifiedBlob{}, err
		}
	}
	if err := w.weightChecks.reserveRun(w.lifeCtx, key.runID, total); err != nil {
		return syncer.VerifiedBlob{}, err
	}
	ctx, cancel := context.WithTimeout(w.lifeCtx, weightHashTimeout)
	defer cancel()
	// Leave half the verification slots available for fresh work.
	select {
	case w.weightChecks.admission <- struct{}{}:
		defer func() { <-w.weightChecks.admission }()
	case <-ctx.Done():
		return syncer.VerifiedBlob{}, ctx.Err()
	}
	select {
	case w.verifySlots <- struct{}{}:
		defer func() { <-w.verifySlots }()
	case <-ctx.Done():
		return syncer.VerifiedBlob{}, ctx.Err()
	}
	dir := filepath.Join(w.weightChecks.root, key.runID)
	return w.blobs.MaterializeVerified(ctx, key.hash, dir, func(size int64) error {
		return w.weightChecks.admit(key, check, size)
	})
}

// PrepareWeightsDirWith validates every hash before calling the resolver.
// Once reserved, earlier digests can outlive their shared cache entries.
func (w *Worker) weightSetBytes(ctx context.Context, runID string, hashes []string) (int64, error) {
	c := &w.weightChecks
	c.mu.Lock()
	run := c.runs[runID]
	if run != nil && run.staged {
		total := run.reserved
		c.mu.Unlock()
		return total, nil
	}
	c.mu.Unlock()
	var total int64
	for _, hash := range hashes {
		if err := ctx.Err(); err != nil {
			return 0, err
		}
		info, err := os.Lstat(filepath.Join(w.root, "cache", "blobs", hash))
		if errors.Is(err, os.ErrNotExist) || (err == nil && !info.Mode().IsRegular()) {
			return 0, fmt.Errorf("%w: blob %s", domain.ErrNotFound, hash)
		}
		if err != nil {
			return 0, err
		}
		if info.Size() > c.limit-total {
			// A bloated cache entry must be repaired before we can refuse
			// the run. Hash without consuming any private staging space.
			return w.verifiedWeightSetBytes(hashes)
		}
		total += info.Size()
	}
	return total, nil
}

func (w *Worker) verifiedWeightSetBytes(hashes []string) (int64, error) {
	var total int64
	var overflow bool
	for _, hash := range hashes {
		blob, err := w.hashBlob(hash)
		if err != nil {
			return 0, err
		}
		if blob.Info.Size() > math.MaxInt64-total {
			overflow = true
			continue // Still check remaining blobs for corruption.
		}
		total += blob.Info.Size()
	}
	if overflow {
		return 0, errWeightRetryExceedsLimit
	}
	return total, nil
}

func (w *Worker) hashBlob(hash string) (syncer.VerifiedBlob, error) {
	verifyCtx, cancel := context.WithTimeout(w.lifeCtx, weightHashTimeout)
	defer cancel()
	select {
	case w.verifySlots <- struct{}{}:
		defer func() { <-w.verifySlots }()
	case <-verifyCtx.Done():
		return syncer.VerifiedBlob{}, verifyCtx.Err()
	}
	return w.blobs.Verify(verifyCtx, hash)
}

// verifiedBlob shares one hash of a blob between concurrent dispatches. A caller that gives up
// does not fail the others, and Shutdown stops the hash.
func (w *Worker) verifiedBlob(ctx context.Context, sha256 string) (string, error) {
	result := w.refVerify.DoChan(sha256, func() (any, error) {
		return w.hashBlob(sha256)
	})
	select {
	case res := <-result:
		if res.Err != nil {
			return "", res.Err
		}
		return res.Val.(syncer.VerifiedBlob).Path, nil
	case <-ctx.Done():
		return "", ctx.Err()
	}
}

func validRefComponent(name string) bool {
	return filepath.IsLocal(name) && name != "." && !strings.ContainsAny(name, "/\\\x00")
}

func (w *Worker) awaitShim(ctx context.Context, dir string, state RunStateFile, done <-chan error) (transport.DispatchResponse, error) {
	delay := firstPoll
	poll := time.NewTimer(delay)
	defer poll.Stop()
	deadline := time.NewTimer(shimWait)
	defer deadline.Stop()
	for {
		current, _, err := readRun(dir, state.RunID)
		if err != nil {
			return transport.DispatchResponse{}, err
		}
		if current.StateSeq > state.StateSeq {
			return w.dispatchResponse(current, false), nil
		}
		select {
		case <-poll.C:
			delay = nextPoll(delay)
			poll.Reset(delay)
		case <-deadline.C:
			return w.dispatchResponse(current, false), nil
		case <-ctx.Done():
			return w.dispatchResponse(current, false), nil
		case shimErr := <-done:
			current, _, err := readRun(dir, state.RunID)
			if err != nil {
				return transport.DispatchResponse{}, err
			}
			if current.StateSeq > state.StateSeq || current.PGID > 0 {
				return w.dispatchResponse(current, false), nil
			}
			return w.shimLaunchFailed(dir, current, fmt.Errorf("shim exited before recording workload state: %v", shimErr))
		}
	}
}

func (w *Worker) shimLaunchFailed(dir string, state RunStateFile, err error) (transport.DispatchResponse, error) {
	exit := RunExitFile{
		RunID: state.RunID, ExitCode: -1, EndedAt: time.Now().UTC(),
		FailureReason: err.Error(),
	}
	if err := publishRunExit(dir, state, exit, 0); err != nil && !errors.Is(err, os.ErrExist) {
		return transport.DispatchResponse{}, err
	}
	state, _, err = readRun(dir, state.RunID)
	return w.dispatchResponse(state, false), err
}

func (w *Worker) dispatchResponse(state RunStateFile, existed bool) transport.DispatchResponse {
	return transport.DispatchResponse{
		NodeInstanceID: w.instanceID, RunID: state.RunID, Status: state.Status, StateSeq: state.StateSeq,
		Accepted: true, AlreadyExisted: existed, PID: state.PID, StartTime: state.StartTime,
	}
}

// The run mutex serializes writers. Keep the first marker immutable:
// its mtime determines whether the leader had already exited. Retries
// publish only a tighter deadline, including for survivor-only cancels.
func createCancelMarker(path string, deadline time.Time) error {
	if info, err := os.Lstat(path); err == nil {
		if !info.Mode().IsRegular() {
			return fmt.Errorf("invalid cancel marker %s", path)
		}
		current, err := cancelDeadline(filepath.Dir(path))
		if err != nil || !deadline.Before(current) {
			return err
		}
		path = filepath.Join(filepath.Dir(path), deadlineFile)
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	return writeJSONAtomic(path, cancelMarker{DeadlineAt: deadline})
}

func (w *Worker) Cancel(ctx context.Context, id string, req transport.CancelRequest) (transport.CancelResponse, error) {
	response := transport.CancelResponse{NodeInstanceID: w.instanceID, RunID: id}
	dir, err := w.runDir(id)
	if err != nil {
		return response, err
	}
	if err := ctx.Err(); err != nil {
		return response, err
	}
	runLock := w.retainRunMutex(id)
	defer w.releaseRunMutex(id)
	runLock.Lock()

	state, err := currentRunState(dir, id)
	if err != nil {
		runLock.Unlock()
		return response, err
	}
	if state.Status.IsTerminal() {
		runLock.Unlock()
		response.Status, response.StateSeq = state.Status, state.StateSeq
		return response, nil
	}
	// A stopped shim may not have reaped a child that already exited.
	// Do not create a marker that would retroactively cancel that exit.
	live, err := hostProcesses.liveLeader(dir, state)
	if err != nil {
		runLock.Unlock()
		return response, err
	}
	timeout := defaultCancelTimeout
	if req.TimeoutSeconds > 0 {
		const maxCancelSeconds = int64(24 * time.Hour / time.Second)
		timeout = time.Duration(min(int64(req.TimeoutSeconds), maxCancelSeconds)) * time.Second
	}
	deadline := time.Now().Add(timeout)
	prior, err := cancelDeadline(dir)
	if err != nil {
		runLock.Unlock()
		return response, err
	}
	if !prior.IsZero() && prior.Before(deadline) {
		deadline = prior
	}
	name := cancelFile
	if state.PID != 0 && !live && !state.CancelRequested {
		// A late cancel affects only verified survivors. Record its deadline
		// before joining an existing escalation, too.
		name = drainFile
		live, err = hostProcesses.liveWorkloadGroup(dir, state)
		if err != nil {
			runLock.Unlock()
			return response, err
		}
	}
	if state.PID == 0 || live || state.CancelRequested {
		err = createCancelMarker(filepath.Join(dir, name), deadline)
		if err != nil && !isPublished(err) {
			runLock.Unlock()
			return response, err
		}
	}
	syncErr := err
	esc, err := w.startCancelEscalation(id, dir, state, deadline)
	runLock.Unlock()
	if err != nil {
		return response, err
	}

	select {
	case <-esc.done:
		response.Status, response.StateSeq = esc.state.Status, esc.state.StateSeq
		return response, errors.Join(syncErr, esc.err)
	case <-ctx.Done():
		// Caller disconnected; background escalation continues independently on w.lifeCtx.
		return response, ctx.Err()
	}
}

func (w *Worker) startCancelEscalation(id, dir string, state RunStateFile, targetDeadline time.Time) (*cancelEscalation, error) {
	w.cancelsMu.Lock()
	defer w.cancelsMu.Unlock()
	if w.lifeCtx.Err() != nil {
		return nil, os.ErrClosed
	}
	if existing, ok := w.cancels[id]; ok {
		existing.shorten(targetDeadline)
		return existing, nil
	}
	esc := &cancelEscalation{
		deadline: targetDeadline,
		reset:    make(chan struct{}, 1),
		done:     make(chan struct{}),
	}
	started := w.goTracked(func() {
		defer func() {
			w.cancelsMu.Lock()
			if w.cancels[id] == esc {
				delete(w.cancels, id)
			}
			w.cancelsMu.Unlock()
			close(esc.done)
		}()
		esc.state, esc.err = hostProcesses.cancelWorkload(w.lifeCtx, dir, state, esc)
	})
	if !started {
		return nil, os.ErrClosed
	}
	w.cancels[id] = esc
	return esc, nil
}

func (p processTable) cancelWorkload(ctx context.Context, dir string, state RunStateFile, esc *cancelEscalation) (RunStateFile, error) {
	delay := firstPoll
	poll := time.NewTimer(delay)
	defer poll.Stop()
	startup := time.NewTimer(time.Until(esc.currentDeadline()))
	defer startup.Stop()
	id := state.RunID
	for state.PGID == 0 && !state.Status.IsTerminal() {
		select {
		case <-ctx.Done():
			return state, ctx.Err()
		case <-esc.reset:
			startup.Reset(time.Until(esc.currentDeadline()))
		case <-startup.C:
			current, err := readRunState(dir, id)
			if err != nil || current.Status.IsTerminal() {
				return current, err
			}
			if current.PGID == 0 {
				return current, fmt.Errorf("waiting for workload group: %w", context.DeadlineExceeded)
			}
			state = current
		case <-poll.C:
			delay = nextPoll(delay)
			poll.Reset(delay)
			var err error
			state, err = readRunState(dir, id)
			if err != nil {
				return state, err
			}
		}
	}
	if state.Status.IsTerminal() {
		return state, nil
	}
	if live, err := p.liveWorkloadGroup(dir, state); err != nil {
		return state, err
	} else if !live {
		return awaitTerminal(ctx, dir, id)
	}
	if err := signalGroup(state.PGID, syscall.SIGTERM); err != nil {
		return state, err
	}
	wait := max(0, time.Until(esc.currentDeadline()))
	deadline := time.NewTimer(wait)
	defer deadline.Stop()
	delay = firstPoll
	poll.Reset(delay)
	// The group can outlive its leader. Wait for descendants even if exit.json exists.
	for processAlive(-state.PGID) {
		select {
		case <-ctx.Done():
			return state, ctx.Err()
		case <-esc.reset:
			if !deadline.Stop() {
				select {
				case <-deadline.C:
				default:
				}
			}
			deadline.Reset(max(0, time.Until(esc.currentDeadline())))
		case <-deadline.C:
			if live, err := p.liveWorkloadGroup(dir, state); err != nil {
				return state, err
			} else if !live {
				return awaitTerminal(ctx, dir, id)
			}
			if err := signalGroup(state.PGID, syscall.SIGKILL); err != nil {
				return state, err
			}
			return awaitTerminal(ctx, dir, id)
		case <-poll.C:
			delay = nextPoll(delay)
			poll.Reset(delay)
		}
	}
	return awaitTerminal(ctx, dir, id)
}

// currentRunState may recover an abandoned launch. Callers hold the run
// mutex so they cannot race Dispatch between rename and lockRun.
func currentRunState(dir, id string) (RunStateFile, error) {
	state, exit, err := readRun(dir, id)
	if err != nil {
		return state, err
	}
	state, _, err = hostProcesses.detectShimLost(dir, state, exit)
	return state, err
}

func readRunState(dir, id string) (RunStateFile, error) {
	state, exit, err := readRun(dir, id)
	if err != nil || state.ShimPID <= 0 {
		return state, err
	}
	state, _, err = hostProcesses.detectShimLost(dir, state, exit)
	return state, err
}

func awaitTerminal(ctx context.Context, dir, id string) (RunStateFile, error) {
	delay := firstPoll
	poll := time.NewTimer(delay)
	defer poll.Stop()
	deadline := time.NewTimer(shimWait)
	defer deadline.Stop()
	for {
		state, err := readRunState(dir, id)
		if err != nil || state.Status.IsTerminal() {
			return state, err
		}
		select {
		case <-ctx.Done():
			return state, ctx.Err()
		case <-deadline.C:
			return state, nil
		case <-poll.C:
			delay = nextPoll(delay)
			poll.Reset(delay)
		}
	}
}

func processAlive(pid int) bool {
	present, _ := processExists(pid)
	return present
}

func processExists(pid int) (bool, error) {
	if pid == 0 {
		return false, nil
	}
	err := syscall.Kill(pid, 0)
	if err == nil || errors.Is(err, syscall.EPERM) {
		return true, nil
	}
	return false, pidQueryError(err)
}

func (w *Worker) UploadTreeTar(ctx context.Context, hash string, r io.Reader) error {
	_, err := w.trees.EnsureTree(ctx, hash, r)
	return err
}

func (w *Worker) UploadBlob(ctx context.Context, hash string, r io.Reader) error {
	_, err := w.blobs.Put(ctx, hash, r)
	return err
}

// Scratch names come from MkdirTemp/CreateTemp, except detached dataset
// generations. Never enter a published run or a resumable incoming dataset.
var scratchName = regexp.MustCompile(`^\.(run|perilea-stage|blob|env)-[0-9]+$`)
var detachedDataset = regexp.MustCompile(`^\.deleting-[a-f0-9]{64}-[A-Z2-7]{26,}$`)

func cleanCrashStaging(runs, trees, blobs, envs, datasets string) {
	sweepScratch(runs, ".run-", true)
	if !realDirectory(filepath.Dir(trees)) {
		return
	}
	// A tree stage has no hash in its name. Any outstanding tree writer
	// makes ownership ambiguous. The blob cache locks its directory.
	if realDirectory(trees) && cacheQuiescent(trees) {
		sweepScratch(trees, ".perilea-stage-", true)
	}
	if realDirectory(blobs) {
		if lease, err := lockRun(blobs); err == nil {
			sweepScratch(blobs, ".blob-", false)
			lease.Close()
		}
	}
	if realDirectory(envs) {
		if cacheQuiescent(envs) {
			sweepScratch(envs, ".env-", false)
		}
		entries, _ := os.ReadDir(envs)
		for _, entry := range entries {
			hash, ok := strings.CutSuffix(entry.Name(), ".project")
			if !ok || !entry.IsDir() || !assetHash.MatchString(hash) {
				continue
			}
			// uv can inherit this lock across daemon death.
			lock := filepath.Join(envs, hash+".lock")
			if !freeCacheLock(lock) {
				continue
			}
			sweepScratch(filepath.Join(envs, entry.Name()), ".env-", false)
		}
	}
	if realDirectory(datasets) {
		entries, _ := os.ReadDir(datasets)
		for _, entry := range entries {
			if entry.IsDir() && domain.ValidAssetName(entry.Name()) {
				sweepScratch(filepath.Join(datasets, entry.Name()), ".deleting-", true)
			}
		}
	}
}

func realDirectory(path string) bool {
	info, err := os.Lstat(path)
	return err == nil && info.IsDir()
}

func freeCacheLock(path string) bool {
	info, err := os.Lstat(path)
	if err != nil || !info.Mode().IsRegular() {
		return false
	}
	f, err := lockRun(path)
	if err != nil {
		return false
	}
	return f.Close() == nil
}

func cacheQuiescent(dir string) bool {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return false
	}
	for _, entry := range entries {
		if strings.HasSuffix(entry.Name(), ".lock") && !freeCacheLock(filepath.Join(dir, entry.Name())) {
			return false
		}
	}
	return true
}

func sweepScratch(dir, prefix string, directories bool) {
	if !realDirectory(dir) {
		return
	}
	entries, _ := os.ReadDir(dir)
	for _, entry := range entries {
		name := entry.Name()
		if !strings.HasPrefix(name, prefix) || (!scratchName.MatchString(name) && !detachedDataset.MatchString(name)) {
			continue
		}
		if entry.IsDir() != directories || (!directories && !entry.Type().IsRegular()) {
			continue
		}
		path := filepath.Join(dir, name)
		lease, err := lockRun(path)
		if err != nil {
			continue
		}
		_ = removeStaging(path)
		lease.Close()
	}
}

// Archived directory modes can prevent unlinking children. Restore
// directory permissions only: staged files may be hard links to live inputs.
func removeStaging(path string) error {
	if err := os.RemoveAll(path); !errors.Is(err, fs.ErrPermission) {
		return err
	}
	if err := filepath.WalkDir(path, func(name string, entry fs.DirEntry, err error) error {
		if err != nil || !entry.IsDir() {
			return err
		}
		return os.Chmod(name, 0700)
	}); err != nil {
		return err
	}
	return os.RemoveAll(path)
}
