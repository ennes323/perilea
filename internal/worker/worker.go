package worker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"maps"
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
	WorkRoot   string
	Version    string
	ShimBinary string
	ShimArgs   []string
	Prober     SystemProber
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
	resultFiles []string
	artifacts   []transport.DiscoveredArtifact
}

type outputScanJob struct {
	dir    string
	done   chan struct{}
	result cachedRunOutputs
	ok     bool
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
	runLocks                  sync.Map
	outputCache               sync.Map
	logTails                  sync.Map // run ID -> cachedLogTail
	refVerify                 singleflight.Group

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
	lifeCtx, lifeCancel := context.WithCancel(context.Background())
	w := &Worker{
		root: root, runsDir: runsDir, instanceID: domain.NewULID(),
		version: cfg.Version, shimBinary: cfg.ShimBinary, shimArgs: slices.Clone(cfg.ShimArgs), prober: cfg.Prober,
		trees: syncer.NewTreeCache(treeDir), blobs: syncer.NewBlobCache(blobDir), lock: lock,
		envs: syncer.NewEnvCache(envDir), datasets: syncer.NewDatasetCache(datasetDir),
		lifeCtx: lifeCtx, lifeCancel: lifeCancel,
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
	if state.Status.IsTerminal() {
		if exitErr == nil {
			return state, &exit, nil
		}
		return state, nil, nil
	}
	// Use the same cancellation cutoff as the shim when exit.json appears before state.json.
	marked, err := cancelRequestedBefore(root.Name(), exit.EndedAt)
	if err != nil {
		return state, nil, err
	}
	state.CancelRequested = state.CancelRequested || marked
	if exitErr == nil {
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
		return state, &exit, nil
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
	if p == "" || p == "." || strings.ContainsAny(p, "\\\x00") || !fs.ValidPath(p) {
		return fmt.Errorf("%w: invalid relative output path %q", domain.ErrInvalidArgument, p)
	}
	return nil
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
		if strings.TrimSpace(art.Name) == "" {
			return transport.DispatchResponse{}, fmt.Errorf("%w: artifact name is required", domain.ErrInvalidArgument)
		}
		if err := validateOutputRelPath(art.Path); err != nil {
			return transport.DispatchResponse{}, err
		}
	}
	lock, _ := w.runLocks.LoadOrStore(spec.RunID, &sync.Mutex{})
	runLock := lock.(*sync.Mutex)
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
		_, preflight, _ = w.envs.Ready(spec.EnvHash)
		return w.dispatchResponse(state, true), nil
	}
	if !errors.Is(err, domain.ErrNotFound) {
		return transport.DispatchResponse{}, err
	}

	preflight, err = w.prepareRun(ctx, dir, spec, state)
	if err != nil {
		return transport.DispatchResponse{}, err
	}
	// Keep the launch fenced even if this Worker dies before the shim
	// writes state. The shim never reads stdin and the workload gets /dev/null.
	// The kernel releases the lock when the last copy of this descriptor closes.
	lease, err := lockRun(dir)
	if err == nil {
		cmd := exec.Command(w.shimBinary, append(slices.Clone(w.shimArgs), dir)...)
		cmd.Stdin = lease
		cmd.SysProcAttr = &syscall.SysProcAttr{Setsid: true}
		err = cmd.Start()
		lease.Close()
		if err == nil {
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
	}

	return w.shimLaunchFailed(dir, state, err)
}

func (w *Worker) prepareRun(ctx context.Context, dir string, spec transport.RunSpec, state RunStateFile) (json.RawMessage, error) {
	if spec.EnvHash != "" && spec.VenvPath != "" {
		return nil, fmt.Errorf("%w: EnvHash and VenvPath are mutually exclusive", domain.ErrInvalidArgument)
	}
	for _, ref := range spec.DatasetRefs {
		if _, exists := spec.DataDirs[ref.Name]; exists {
			return nil, fmt.Errorf("%w: dataset %q appears in both DataDirs and DatasetRefs", domain.ErrInvalidArgument, ref.Name)
		}
	}
	for alias, ref := range spec.RefBlobs {
		if _, exists := spec.Refs[alias]; exists {
			return nil, fmt.Errorf("%w: alias %q appears in both Refs and RefBlobs", domain.ErrInvalidArgument, alias)
		}
		if !validRefComponent(alias) || !validRefComponent(ref.Name) {
			return nil, fmt.Errorf("%w: invalid reference alias or filename %q/%q", domain.ErrInvalidArgument, alias, ref.Name)
		}
	}

	effective := spec
	var preflight json.RawMessage
	if spec.EnvHash != "" {
		path, probe, ready := w.envs.Ready(spec.EnvHash)
		if !ready {
			return nil, fmt.Errorf("%w: env %s is not ready", domain.ErrNotFound, spec.EnvHash)
		}
		effective.VenvPath, preflight = path, probe
	}
	if len(spec.DatasetRefs) > 0 {
		// The reservation lasts until the run directory is published, where DeleteDataset finds it.
		release, err := w.reserveDatasets(spec.DatasetRefs)
		if err != nil {
			return nil, err
		}
		defer release()
		effective.DataDirs = make(map[string]string, len(spec.DataDirs)+len(spec.DatasetRefs))
		maps.Copy(effective.DataDirs, spec.DataDirs)
		for _, ref := range spec.DatasetRefs {
			path, ready := w.datasets.Ready(ref.Name, ref.ManifestHash)
			if !ready {
				return nil, fmt.Errorf("%w: dataset %s@%s is not ready", domain.ErrNotFound, ref.Name, ref.ManifestHash)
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
		return nil, err
	}
	disk.Argv, disk.EnvOverlay = argv, overlay

	staging, err := os.MkdirTemp(w.runsDir, ".run-")
	if err != nil {
		return nil, err
	}
	defer os.RemoveAll(staging)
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
			return os.Link(source, filepath.Join(refDir, ref.Name))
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
		for _, ref := range spec.BaseWeights {
			weights = append(weights, syncer.WeightRef{Name: ref.Name, SHA256: ref.SHA256})
		}
		return w.blobs.PrepareWeightsDir(groupCtx, weights, weightsDir)
	})
	// Staging is unpublished, so the control files need no temporary names of their own.
	group.Go(func() error { return writeJSON(filepath.Join(staging, specFile), disk) })
	group.Go(func() error { return writeJSON(filepath.Join(staging, stateFile), state) })
	if err := group.Wait(); err != nil {
		return nil, err
	}
	if err := os.Mkdir(filepath.Join(staging, "out"), 0o700); err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return preflight, os.Rename(staging, dir)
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

// verifiedBlob shares one hash of a blob between concurrent dispatches. A caller that gives up
// does not fail the others, and Shutdown stops the hash.
func (w *Worker) verifiedBlob(ctx context.Context, sha256 string) (string, error) {
	result := w.refVerify.DoChan(sha256, func() (any, error) {
		return w.blobs.VerifiedPath(w.lifeCtx, sha256)
	})
	select {
	case res := <-result:
		path, _ := res.Val.(string)
		return path, res.Err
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
			if current.StateSeq > state.StateSeq {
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
	if err := finishRun(dir, state, exit); err != nil {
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

// A retry must not move the first request's timestamp past leader exit.
func createCancelMarker(path string, deadline time.Time) error {
	marker, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if errors.Is(err, os.ErrExist) {
		return nil
	}
	if err != nil {
		return err
	}
	if err := json.NewEncoder(marker).Encode(cancelMarker{DeadlineAt: deadline}); err != nil {
		marker.Close()
		return err
	}
	return marker.Close()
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
	lock, _ := w.runLocks.LoadOrStore(id, &sync.Mutex{})
	runLock := lock.(*sync.Mutex)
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
	if state.PID == 0 || live {
		if err := createCancelMarker(filepath.Join(dir, cancelFile), deadline); err != nil {
			runLock.Unlock()
			return response, err
		}
	}
	esc, err := w.startCancelEscalation(id, dir, state, deadline)
	runLock.Unlock()
	if err != nil {
		return response, err
	}

	select {
	case <-esc.done:
		response.Status, response.StateSeq = esc.state.Status, esc.state.StateSeq
		return response, esc.err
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
	startup := time.NewTimer(shimWait)
	defer startup.Stop()
	id := state.RunID
	for state.PGID == 0 && !state.Status.IsTerminal() {
		select {
		case <-ctx.Done():
			return state, ctx.Err()
		case <-startup.C:
			return readRunState(dir, id)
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
	// A late cancel owns the group's timeout too, but must never mark
	// an already exited (possibly unreaped) leader as cancelled.
	if marked, err := cancelRequestedBefore(dir, time.Time{}); err != nil {
		return state, err
	} else if !marked {
		path := filepath.Join(dir, drainFile)
		if err := createCancelMarker(path, esc.currentDeadline()); err != nil {
			return state, err
		}
		// The shim removes the marker after draining, even if this Worker stops.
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
