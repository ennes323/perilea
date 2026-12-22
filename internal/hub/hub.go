// Package hub owns the Perilea ledger and coordinates Workers.
package hub

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"golang.org/x/sync/singleflight"

	"github.com/ennes323/perilea/internal/domain"
	"github.com/ennes323/perilea/internal/gitstore"
	"github.com/ennes323/perilea/internal/store"
	"github.com/ennes323/perilea/internal/syncer"
	"github.com/ennes323/perilea/internal/transport"
)

type WorkerRPC interface {
	Probe(context.Context) (transport.WorkerProbe, error)
	Dispatch(context.Context, transport.DispatchRequest) (transport.DispatchResponse, error)
	Cancel(context.Context, string, transport.CancelRequest) (transport.CancelResponse, error)
	LogsTail(context.Context, string, transport.LogsTailRequest) (transport.LogsTailResponse, error)
	UploadTreeTar(context.Context, string, io.Reader) error
	UploadBlob(context.Context, string, io.Reader) error
	FetchRunFile(context.Context, string, string, io.Writer) error
}

type assetRPC interface {
	PrepareEnv(context.Context, string, transport.PrepareEnvRequest) (transport.EnvStatus, error)
	EnvStatus(context.Context, string) (transport.EnvStatus, error)
	PrepareDataset(context.Context, string, string) (transport.DatasetStatus, error)
	CommitDataset(context.Context, string, string, transport.CommitDatasetRequest) (transport.DatasetStatus, error)
	DeleteDataset(context.Context, string, string) error
}

var (
	_ WorkerRPC            = (*transport.WorkerClient)(nil)
	_ assetRPC             = (*transport.WorkerClient)(nil)
	_ transport.HubHandler = (*Hub)(nil)
)

type Config struct {
	HubHome            string
	DistDir            string
	Version            string
	PollInterval       time.Duration
	DisconnectTimeout  time.Duration
	ProbeTimeout       time.Duration
	PreflightTimeout   time.Duration
	CollectTimeout     time.Duration
	WorkerFactory      func(domain.Node) (WorkerRPC, error)
	SSHCheck           func(context.Context, domain.Node) (string, error)
	EphemeralBootstrap func(context.Context, domain.Node) error
	EphemeralTeardown  func(context.Context, domain.Node) error
	PersistentUpgrade  func(context.Context, domain.Node) error
	RsyncPush          func(context.Context, syncer.RsyncJob) (syncer.RsyncStats, error)
	Clock              func() time.Time
}

// Hub lock order (arrows show nesting, braces show alternatives):
//
//	lifecycleMu (R/W) -> reconcileMu (R/W) -> workspaceGate (R)
//	reconcileMu -> {registry.mu, metadata.mu, envHashMu, prep.mu, collector.mu,
//	                probeMu, events.mu, ledger writes and transactions}
//	gcMu -> reconcileMu -> ledger writes
//	gcMu -> {registry.mu, metadata.mu}
//	passMu -> reconcileMu (W) -> {workspaceGate (R), registry.mu}
//	passMu -> {probeMu, collector.mu}
//	lifecycleMu (R) or passMu -> uploadMu -> {registry.mu, prep.mu, timerMu, transferPipe.changed.L}
//	  (ensureBaseWeight also awaits a prepare job and may call probeNode on explicit sync under uploadMu)
//	lifecycleMu (R) -> workspaceGate (W) -> Git workspace close callback -> metadata.mu
//	serverMu -> {reconcileMu, collector.mu, prep.mu, relayMu, registry.mu, store.Close} during shutdown
//
// Snapshot creation holds lifecycleMu (R) and releases snapshotMu before
// taking the per-key snapshotLock for the ledger write. In conclude.go,
// BeforeCommit takes evidence.mu inside a ledger transaction under lifecycleMu (R).
//
// Release registry.mu before preparation, collection or event notification.
// Leaf locks (no nested Hub mutexes) are metadata.mu, envHashMu, probeMu,
// snapshotMu, events.mu, evidence.mu, collector.mu and prep.mu. relayMu coordinates
// relayWG and holds the internal mutex of relays (singleflight.Group).
type Hub struct {
	cfg       Config
	startedAt time.Time
	store     *store.Store
	git       *gitstore.Store
	blobs     *syncer.BlobCache

	daemonCtx    context.Context
	cancelDaemon context.CancelFunc

	serverMu sync.Mutex
	server   *runningServer
	closed   bool

	polling atomic.Bool // Atomic, independent of serverMu.

	// For publication, take lifecycleMu before reconcileMu, then workspaceGate.
	// ManageLedger holds it for writing. A request that resolves names to write holds it for
	// reading until its ledger rows and Git refs exist, and releases it before scheduling.
	lifecycleMu sync.RWMutex
	// Take the read side inside reconcileMu for publication and state changes.
	// Close takes only the write side before Git and never takes reconcileMu.
	workspaceGate sync.RWMutex

	snapshotMu sync.Mutex
	snapshots  map[[2]string]*snapshotLock

	gcMu sync.Mutex

	metadata runMetadataStore
	events   eventBroker
	evidence evidenceCache

	registry workerRegistry

	prep          *prepareCoordinator
	datasetBinds  singleflight.Group
	readDatasetFn func(context.Context, domain.DatasetSpec) (syncer.BindResult, syncer.Manifest, error)

	relays        singleflight.Group
	relayMu       sync.Mutex
	relayContexts map[string]*relayContext
	relayWG       sync.WaitGroup

	envHashMu    sync.Mutex
	envHashCache map[envSource]string

	passMu sync.Mutex

	reconcileMu      sync.RWMutex
	bootstrapping    map[string]domain.Node
	capacityMu       sync.Mutex
	capacityReasons  map[string]string
	firstFailAt      map[string]time.Time
	dispatchAttempts map[string]dispatchRetryState
	inflightDispatch map[string]*runOperation
	drainLimit       time.Duration
	scheduling       map[chan struct{}]context.CancelFunc
	dirtyPlans       bool

	// These channels synchronize independently of reconcileMu.
	dispatchSlots chan struct{}
	cancelSlots   chan struct{}
	scheduleCh    chan struct{}

	probeMu      sync.Mutex
	probeTargets map[string]bool
	probeAfter   map[string]time.Time

	collector outputCollector
}

type snapshotLock struct {
	sync.Mutex
	users int // Protected by Hub.snapshotMu.
}

type runningServer struct {
	unix       *transport.UnixServer
	cancelPoll context.CancelFunc
	pollDone   chan struct{}
	serveDone  chan struct{}
	serveErr   error
}

func Open(ctx context.Context, cfg Config) (*Hub, error) {
	if cfg.HubHome == "" {
		return nil, fmt.Errorf("%w: Hub home is required", domain.ErrInvalidArgument)
	}
	home, err := filepath.Abs(cfg.HubHome)
	if err != nil {
		return nil, err
	}
	cfg.HubHome = home
	if cfg.Version == "" {
		cfg.Version = "dev"
	}
	if cfg.PollInterval <= 0 {
		cfg.PollInterval = 15 * time.Second
	}
	if cfg.DisconnectTimeout <= 0 {
		cfg.DisconnectTimeout = time.Minute
	}
	if cfg.ProbeTimeout <= 0 {
		cfg.ProbeTimeout = min(cfg.DisconnectTimeout, max(10*time.Second, cfg.PollInterval))
	}
	if cfg.PreflightTimeout <= 0 {
		cfg.PreflightTimeout = 30 * time.Second
	}
	if cfg.CollectTimeout <= 0 {
		cfg.CollectTimeout = 30 * time.Minute
	}
	if cfg.Clock == nil {
		cfg.Clock = time.Now
	}
	if cfg.WorkerFactory == nil {
		cfg.WorkerFactory = func(node domain.Node) (WorkerRPC, error) {
			switch {
			case node.Mode == domain.NodeModeLocal:
				return transport.NewWorkerClient(transport.WorkerSocketPath(node.WorkRoot)), nil
			case node.Mode.IsRemote():
				return transport.NewSSHWorkerClient(transport.SSHOptions{Target: node.SSHTarget, WorkRoot: node.WorkRoot})
			default:
				return nil, fmt.Errorf("%w: worker mode %q is unsupported", domain.ErrInvalidArgument, node.Mode)
			}
		}
	}
	if cfg.SSHCheck == nil {
		cfg.SSHCheck = func(ctx context.Context, node domain.Node) (string, error) {
			return transport.CheckSSH(ctx, transport.SSHOptions{Target: node.SSHTarget, WorkRoot: node.WorkRoot})
		}
	}
	if cfg.EphemeralBootstrap == nil {
		distDir, hubHome := cfg.DistDir, cfg.HubHome
		cfg.EphemeralBootstrap = func(ctx context.Context, node domain.Node) error {
			opts := transport.SSHOptions{Target: node.SSHTarget, WorkRoot: node.WorkRoot}
			platform, err := transport.DetectRemotePlatform(ctx, opts)
			if err != nil {
				return err
			}
			binary, err := transport.ResolveDistBinary(distDir, hubHome, platform.GOOS, platform.GOARCH)
			if err != nil {
				return err
			}
			return transport.DeployAndStartEphemeral(ctx, opts, binary)
		}
	}
	if cfg.EphemeralTeardown == nil {
		cfg.EphemeralTeardown = func(ctx context.Context, node domain.Node) error {
			return transport.TeardownEphemeral(ctx, transport.SSHOptions{Target: node.SSHTarget, WorkRoot: node.WorkRoot})
		}
	}
	if cfg.PersistentUpgrade == nil {
		distDir, hubHome := cfg.DistDir, cfg.HubHome
		cfg.PersistentUpgrade = func(ctx context.Context, node domain.Node) error {
			opts := transport.SSHOptions{Target: node.SSHTarget, WorkRoot: node.WorkRoot}
			platform, err := transport.DetectRemotePlatform(ctx, opts)
			if err != nil {
				return err
			}
			binary, err := transport.ResolveDistBinary(distDir, hubHome, platform.GOOS, platform.GOARCH)
			if err != nil {
				return err
			}
			return transport.UpgradePersistentWorker(ctx, opts, binary)
		}
	}

	if cfg.RsyncPush == nil {
		cfg.RsyncPush = syncer.RsyncPush
	}

	if err := transport.EnsureServiceRoot(home); err != nil {
		return nil, err
	}
	for _, dir := range []string{"runs", "blobs", "cache/manifests", "locks", "tmp"} {
		if err := os.MkdirAll(filepath.Join(home, dir), 0o700); err != nil {
			return nil, err
		}
	}
	ledger, err := store.Open(ctx, filepath.Join(home, "hub.db"))
	if err != nil {
		return nil, err
	}
	git, err := gitstore.Open(ctx, filepath.Join(home, "code.git"))
	if err != nil {
		return nil, errors.Join(err, ledger.Close())
	}
	daemonCtx, cancelDaemon := context.WithCancel(context.Background())
	h := &Hub{
		cfg: cfg, startedAt: cfg.Clock().UTC(), store: ledger, git: git,
		blobs:     syncer.NewBlobCache(filepath.Join(home, "blobs")),
		daemonCtx: daemonCtx, cancelDaemon: cancelDaemon,
		registry: workerRegistry{
			clients:      make(map[string]*workerConnection),
			bulk:         make(map[string]*bulkQueue),
			versionSkews: make(map[string]map[string]bool),
			ephemeralOps: make(map[string]ephemeralOperation),
		},
		relayContexts:    make(map[string]*relayContext),
		bootstrapping:    make(map[string]domain.Node),
		envHashCache:     make(map[envSource]string),
		firstFailAt:      make(map[string]time.Time),
		metadata:         runMetadataStore{home: home, byID: make(map[string]runMetadata)},
		dispatchAttempts: make(map[string]dispatchRetryState),
		scheduleCh:       make(chan struct{}, 1),
		probeTargets:     make(map[string]bool),
		probeAfter:       make(map[string]time.Time),
		snapshots:        make(map[[2]string]*snapshotLock),
		dispatchSlots:    make(chan struct{}, 8),
		cancelSlots:      make(chan struct{}, 8),
		inflightDispatch: make(map[string]*runOperation),
		drainLimit:       5 * time.Second,
		scheduling:       make(map[chan struct{}]context.CancelFunc),
		events:           eventBroker{notifyByScope: make(map[eventScope]map[chan struct{}]struct{})},
		dirtyPlans:       true,
		collector:        outputCollector{runs: make(map[string]*pendingRunOutputs)},
		evidence:         evidenceCache{byID: make(map[string]domain.CompareEvidence)},
	}
	h.prep = newPrepareCoordinator(h)
	return h, nil
}

func (h *Hub) SocketPath() string        { return filepath.Join(h.cfg.HubHome, "hub.sock") }
func (h *Hub) Store() *store.Store       { return h.store }
func (h *Hub) GitStore() *gitstore.Store { return h.git }

func getRunsMap(ctx context.Context, st *store.Store, ids []string, cache *briefCache) (map[string]domain.Run, error) {
	if len(ids) == 0 {
		return nil, nil
	}
	if cache == nil {
		return st.GetRunsByIDs(ctx, ids)
	}
	var missing []string
	for _, id := range ids {
		if _, ok := cache.runs[id]; ok || cache.missingRuns[id] {
			continue
		}
		missing = append(missing, id)
	}
	if len(missing) > 0 {
		fetched, err := st.GetRunsByIDs(ctx, missing)
		if err != nil {
			return nil, err
		}
		if cache.runs == nil {
			cache.runs = make(map[string]domain.Run, len(fetched))
		}
		for _, id := range missing {
			if run, ok := fetched[id]; ok {
				cache.runs[id] = run
			} else {
				if cache.missingRuns == nil {
					cache.missingRuns = make(map[string]bool)
				}
				cache.missingRuns[id] = true
			}
		}
	}
	return cache.runs, nil
}

func (h *Hub) runMetadataPath(runID string) string {
	return h.metadata.path(runID)
}

func (h *Hub) saveRunMetadata(runID string, meta runMetadata) error {
	return h.metadata.save(runID, meta)
}

func (h *Hub) removeRunMetadata(runID string) error {
	return h.metadata.remove(runID)
}

func (h *Hub) loadRunMetadata(runID string) (runMetadata, bool, error) {
	return h.metadata.load(runID)
}

func writeHubJSON(path string, value any) error {
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return err
	}
	file, err := os.CreateTemp(dir, ".hub-json-")
	if err != nil {
		return err
	}
	defer os.Remove(file.Name())
	if err := errors.Join(json.NewEncoder(file).Encode(value), file.Close()); err != nil {
		return err
	}
	return os.Rename(file.Name(), path)
}

func (h *Hub) workerFor(ctx context.Context, node domain.Node) (*workerConnection, error) {
	return h.registry.workerFor(ctx, node, h.store, h.cfg.WorkerFactory)
}

func (h *Hub) newWorkerConnection(node domain.Node) (*workerConnection, error) {
	return newWorkerConnection(node, h.cfg.WorkerFactory)
}

func (h *Hub) dropWorker(node domain.Node, conn *workerConnection) {
	h.registry.evict(node, conn, true)
}

func (h *Hub) workerRPCFailed(ctx context.Context, node domain.Node, conn *workerConnection, err error) {
	if err != nil && ctx.Err() == nil && !transport.IsResponseError(err) {
		h.registry.evict(node, conn, false)
	}
}

func (h *Hub) acquireBulk(ctx context.Context, nodeID string, completion bool) (func(), error) {
	return h.registry.acquireBulk(ctx, nodeID, completion)
}

func (h *Hub) bulkTransfer(ctx context.Context, node domain.Node, completion bool, transfer func(context.Context, *workerConnection, func()) error) error {
	release, err := h.acquireBulk(ctx, node.ID, completion)
	if err != nil {
		return err
	}
	defer release()
	// A control reconnect can replace the client before admission.
	worker, err := h.workerFor(ctx, node)
	if err != nil {
		return err
	}
	return withTransferProgress(ctx, h.cfg.ProbeTimeout, func(ctx context.Context, progress func()) error {
		return transfer(ctx, worker, progress)
	})
}

func (h *Hub) kick(ids ...string) {
	h.probeMu.Lock()
	if len(ids) == 0 {
		h.probeTargets[""] = true
	}
	for _, id := range ids {
		h.probeTargets[id] = true
	}
	h.probeMu.Unlock()
	select {
	case h.scheduleCh <- struct{}{}:
	default:
	}
}

func (h *Hub) resetProbe(id string) {
	h.probeMu.Lock()
	delete(h.probeAfter, id)
	h.probeMu.Unlock()
}

func (h *Hub) dispatchTimeout() time.Duration {
	return max(h.cfg.ProbeTimeout, 30*time.Second)
}

func (h *Hub) StartServer() error {
	_, err := h.startServer()
	return err
}

func (h *Hub) startServer() (*runningServer, error) {
	h.serverMu.Lock()
	defer h.serverMu.Unlock()

	if h.closed || h.server != nil {
		return nil, fmt.Errorf("%w: Hub is closed or already serving", domain.ErrConflict)
	}
	unix, err := transport.NewUnixServer(h.SocketPath(), transport.NewHubHTTPHandler(h))
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithCancel(h.daemonCtx)
	server := &runningServer{
		unix: unix, cancelPoll: cancel, pollDone: make(chan struct{}), serveDone: make(chan struct{}),
	}
	h.server = server
	h.polling.Store(true)

	go func() {
		defer close(server.serveDone)
		defer cancel()
		server.serveErr = unix.Serve()
	}()
	go func() {
		defer close(server.pollDone)
		defer h.polling.Store(false)
		h.poll(ctx)
	}()

	return server, nil
}

// Each node has at most one background probe in flight. A wakeup while a
// probe is running requests a fresh observation after that probe returns.
func (h *Hub) poll(ctx context.Context) {
	activeInterval := max(time.Nanosecond, h.cfg.PollInterval/3)
	ticker := time.NewTicker(activeInterval)
	defer ticker.Stop()
	var group sync.WaitGroup
	defer group.Wait()
	done := make(chan string)
	running := make(map[string]bool)
	repeat := make(map[string]bool)
	start := func(node domain.Node) {
		if running[node.ID] {
			repeat[node.ID] = true
			return
		}
		running[node.ID] = true
		group.Go(func() {
			if err := h.pollNode(ctx, node); err != nil && ctx.Err() == nil {
				slog.Warn("Hub node poll failed", "node", node.Name, "error", err)
			}
			select {
			case done <- node.ID:
			case <-ctx.Done():
			}
		})
	}
	tick := 0
	for ctx.Err() == nil {
		var targets map[string]bool
		full := tick == 0
		if tick != 0 {
			select {
			case <-ctx.Done():
				return
			case id := <-done:
				delete(running, id)
				if repeat[id] {
					delete(repeat, id)
					if node, err := h.store.GetNodeByID(ctx, id); err == nil {
						start(node)
					}
				}
				continue
			case <-ticker.C:
				full = tick%3 == 0
				tick++
			case <-h.scheduleCh:
				h.probeMu.Lock()
				targets, h.probeTargets = h.probeTargets, make(map[string]bool)
				h.probeMu.Unlock()
			}
		} else {
			tick++
		}
		nodes, err := h.store.ListNodes(ctx, false)
		if err != nil {
			if ctx.Err() == nil {
				slog.Warn("Hub node list failed", "error", err)
			}
			continue
		}
		if targets != nil || full {
			h.reconcileMu.Lock()
			if h.dirtyPlans {
				err = h.advancePlansLocked(ctx)
			}
			h.reconcileMu.Unlock()
			if err != nil && ctx.Err() == nil {
				slog.Warn("Hub plan advancement failed", "error", err)
			}
		}
		if !full {
			targets, err = h.candidateProbes(ctx, nodes, targets)
			if err != nil && ctx.Err() == nil {
				slog.Warn("Hub probe selection failed", "error", err)
			}
		}
		now := h.cfg.Clock()
		for _, node := range nodes {
			if !full && !targets[node.ID] {
				continue
			}
			h.probeMu.Lock()
			after := h.probeAfter[node.ID]
			h.probeMu.Unlock()
			if now.Before(after) {
				continue
			}
			start(node)
		}
	}
}

// The fast timer follows active runs. A capacity wake also refreshes eligible
// destinations, including a downstream step pinned to a different node.
func (h *Hub) candidateProbes(ctx context.Context, nodes []domain.Node, targets map[string]bool) (map[string]bool, error) {
	statuses := []domain.RunStatus{}
	if targets == nil || targets[""] {
		statuses = append(statuses, domain.RunStatusAssigned, domain.RunStatusPreparing, domain.RunStatusRunning)
	}
	if targets != nil {
		statuses = append(statuses, domain.RunStatusQueued)
	} else {
		targets = make(map[string]bool)
	}
	runs, err := h.store.ListRunsByStatus(ctx, statuses...)
	if err != nil {
		return targets, err
	}
	specs := make(planSpecs)
	plans := make(map[string]domain.Plan)
	var probeErr error
	for _, run := range runs {
		if err := ctx.Err(); err != nil {
			return targets, errors.Join(probeErr, err)
		}
		if run.Status != domain.RunStatusQueued {
			targets[run.NodeID] = true
			continue
		}
		if id := run.CreatedByPlanID; id != "" && plans[id].ID == "" {
			plan, err := h.store.GetPlanByID(ctx, id)
			if err != nil {
				probeErr = errors.Join(probeErr, fmt.Errorf("select probes for run %s: %w", run.ID, err))
				continue
			}
			plans[id] = plan
		}
		meta, err := h.runMetadataForPass(ctx, run, plans[run.CreatedByPlanID], specs)
		if err != nil {
			probeErr = errors.Join(probeErr, fmt.Errorf("select probes for run %s: %w", run.ID, err))
			continue
		}
		for _, node := range nodes {
			if node.Status != domain.NodeStatusOnline || (run.Scope == domain.RunScopePlan && node.Mode != domain.NodeModeLocal) {
				continue
			}
			allowed := meta.AllowedNodes
			if len(allowed) == 0 || slices.Contains(allowed, "auto") || slices.Contains(allowed, node.ID) || slices.Contains(allowed, node.Name) {
				targets[node.ID] = true
			}
		}
	}
	return targets, errors.Join(probeErr, ctx.Err())
}

func (h *Hub) Serve(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	server, err := h.startServer()
	if err != nil {
		return err
	}
	select {
	case <-ctx.Done():
	case <-server.serveDone:
	}

	stopCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	h.serverMu.Lock()
	defer h.serverMu.Unlock()
	if h.server != server {
		return server.serveErr
	}
	return h.shutdownServer(stopCtx)
}

func (h *Hub) Shutdown(ctx context.Context) error {
	h.serverMu.Lock()
	defer h.serverMu.Unlock()
	return h.shutdownServer(ctx)
}

func (h *Hub) Close() error {
	h.serverMu.Lock()
	defer h.serverMu.Unlock()
	if h.closed {
		return nil
	}
	h.closed = true
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	h.cancelDaemon()
	h.drainOperations()
	// Synchronize with collection registration before waiting for workers.
	h.collector.syncRegistration()
	err := h.shutdownServer(ctx)
	h.collector.wait()
	h.prep.Close()
	// Relays outlive individual callers. Synchronize with the final registration
	// before closing the clients and ledger they use.
	h.relayMu.Lock()
	h.relayMu.Unlock()
	h.relayWG.Wait()
	err = errors.Join(err, h.registry.Close())
	return errors.Join(err, h.store.Close())
}

// The scheduler may start another pass after a dispatch returns. Stop the
// enclosing request too, so a late reply cannot start a read after Close.
// Called with reconcileMu held, just like scheduleOnceLocked.
func (h *Hub) scheduleRequestLocked(ctx context.Context) error {
	if err := h.daemonCtx.Err(); err != nil {
		return err
	}
	ctx, cancel := context.WithCancel(ctx)
	// Caller cancellation is not proof that uploads or parallel assignments
	// have returned. Close waits for completion separately from cancellation.
	done := make(chan struct{})
	h.scheduling[done] = cancel
	defer close(done)
	defer delete(h.scheduling, done)
	defer cancel()
	return h.scheduleOnceLocked(ctx)
}

// Once daemonCtx is cancelled, admissions under reconcileMu fail. Snapshot
// the existing gates and give them one shared grace period, including any
// cancellation reserved behind dispatch. Never wait for an RPC under the lock.
func (h *Hub) drainOperations() {
	timer := time.NewTimer(h.drainLimit)
	defer timer.Stop()
	h.reconcileMu.Lock()
	pending := make([]<-chan struct{}, 0, len(h.inflightDispatch)+len(h.scheduling))
	for _, op := range h.inflightDispatch {
		pending = append(pending, op.done)
	}
	for done := range h.scheduling {
		pending = append(pending, done)
	}
	h.reconcileMu.Unlock()
drain:
	for _, done := range pending {
		select {
		case <-done:
		case <-timer.C:
			break drain
		}
	}
	h.reconcileMu.Lock()
	defer h.reconcileMu.Unlock()
	for _, cancel := range h.scheduling {
		cancel()
	}
	// An uncooperative Worker may return after Close. Publish the timeout
	// now and fence its reply before closing shared resources.
	for id, op := range h.inflightDispatch {
		h.finishOperationLocked(id, op, domain.Run{ID: id}, context.DeadlineExceeded)
	}
}

// shutdownServer stops the server and poller and waits until both have stopped.
// Caller must hold h.serverMu.
func (h *Hub) shutdownServer(ctx context.Context) error {
	server := h.server
	if server == nil {
		return nil
	}
	server.cancelPoll()
	err := server.unix.Shutdown(ctx)
	for _, done := range []chan struct{}{server.serveDone, server.pollDone} {
		select {
		case <-done:
		case <-ctx.Done():
			return errors.Join(err, ctx.Err())
		}
	}
	h.server = nil
	return errors.Join(err, server.serveErr)
}
