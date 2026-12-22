package hub

import (
	"context"
	"errors"
	"fmt"
	"io"
	"slices"
	"sync"

	"github.com/ennes323/perilea/internal/domain"
	"github.com/ennes323/perilea/internal/store"
	"github.com/ennes323/perilea/internal/transport"
)

type workerRegistry struct {
	mu           sync.Mutex
	clients      map[string]*workerConnection
	bulk         map[string]*bulkQueue // Keyed by node ID across connection generations.
	versionSkews map[string]map[string]bool
	ephemeralOps map[string]ephemeralOperation
}

type workerConnection struct {
	uploadMu sync.Mutex
	uploaded map[string]bool // Protected by uploadMu.
	WorkerRPC
	mode      domain.NodeMode
	workRoot  string
	sshTarget string
	// registry.mu protects cache and version.
	cache   transport.WorkerCacheSummary
	version string
}

func (r *workerRegistry) workerFor(ctx context.Context, node domain.Node, ledger *store.Store, factory func(domain.Node) (WorkerRPC, error)) (*workerConnection, error) {
	r.mu.Lock()
	if r.ephemeralOps[node.Name] == ephemeralCleaning {
		r.mu.Unlock()
		return nil, fmt.Errorf("%w: remote cleanup in progress for node %s", domain.ErrConflict, node.Name)
	}
	old := r.clients[node.ID]
	if old.matches(node) {
		r.mu.Unlock()
		return old, nil
	}
	if r.clients == nil {
		r.mu.Unlock()
		return nil, fmt.Errorf("%w: Hub is closed", domain.ErrConflict)
	}
	// The poller can hold a node snapshot from before registration or retirement.
	if node.RetiredAt == nil {
		r.mu.Unlock()
		current, err := ledger.GetNodeByID(ctx, node.ID)
		r.mu.Lock()
		if r.clients == nil || r.ephemeralOps[node.Name] == ephemeralCleaning {
			r.mu.Unlock()
			return nil, fmt.Errorf("%w: node %s is unavailable", domain.ErrConflict, node.Name)
		}
		if r.clients[node.ID] != old {
			r.mu.Unlock()
			return r.workerFor(ctx, node, ledger, factory)
		}
		if err != nil {
			r.mu.Unlock()
			return nil, err
		}
		if !sameWorkerEndpoint(current, node) {
			r.mu.Unlock()
			return nil, fmt.Errorf("%w: worker endpoint changed for node %s", domain.ErrConflict, node.Name)
		}
	}
	conn, err := newWorkerConnection(node, factory)
	if err == nil {
		r.clients[node.ID] = conn
	} else {
		delete(r.clients, node.ID)
	}
	r.mu.Unlock()
	if old != nil {
		_ = closeWorker(old.WorkerRPC)
	}
	return conn, err
}

func newWorkerConnection(node domain.Node, factory func(domain.Node) (WorkerRPC, error)) (*workerConnection, error) {
	rpc, err := factory(node)
	if err != nil {
		return nil, err
	}
	return &workerConnection{WorkerRPC: rpc, mode: node.Mode, workRoot: node.WorkRoot, sshTarget: node.SSHTarget}, nil
}

func (conn *workerConnection) matches(node domain.Node) bool {
	return conn != nil && conn.mode == node.Mode && conn.workRoot == node.WorkRoot && conn.sshTarget == node.SSHTarget
}

func sameWorkerEndpoint(a, b domain.Node) bool {
	return a.Mode == b.Mode && a.WorkRoot == b.WorkRoot && a.SSHTarget == b.SSHTarget
}

func (r *workerRegistry) current(id string) *workerConnection {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.clients[id]
}

// A nil active connection leaves the candidate with the caller after shutdown.
func (r *workerRegistry) installRegistered(node domain.Node, instanceID string, candidate *workerConnection) (active, displaced *workerConnection) {
	r.mu.Lock()
	defer r.mu.Unlock()
	old := r.clients[node.ID]
	if old.matches(node) && r.bulk[node.ID] != nil && node.InstanceID == instanceID {
		return old, nil
	}
	if r.clients == nil {
		return nil, nil
	}
	r.clients[node.ID] = candidate
	return candidate, old
}

func (r *workerRegistry) installUpgrade(id string, candidate *workerConnection) (previous *workerConnection, installed bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.clients == nil {
		return nil, false
	}
	previous = r.clients[id]
	r.clients[id] = candidate
	return previous, true
}

// Closing an SSH client tears down both pools. Let the control pool redial
// while bulk requests are live, unless the endpoint itself is going away.
func (r *workerRegistry) evict(node domain.Node, conn *workerConnection, force bool) {
	r.mu.Lock()
	if !force && r.bulk[node.ID] != nil {
		r.mu.Unlock()
		return
	}
	if r.clients[node.ID] != conn || conn == nil {
		r.mu.Unlock()
		return
	}
	delete(r.clients, node.ID)
	r.mu.Unlock()
	_ = closeWorker(conn.WorkerRPC)
}

func closeWorker(worker WorkerRPC) error {
	if closer, ok := worker.(io.Closer); ok {
		return closer.Close()
	}
	return nil
}

func (r *workerRegistry) ephemeralOperation(name string) ephemeralOperation {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.ephemeralOps[name]
}

func (r *workerRegistry) setEphemeralOperation(name string, op ephemeralOperation) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if op == 0 {
		delete(r.ephemeralOps, name)
	} else {
		r.ephemeralOps[name] = op
	}
}

func (r *workerRegistry) FenceAndEvict(node domain.Node) *workerConnection {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.ephemeralOps[node.Name] = ephemeralCleaning
	worker := r.clients[node.ID]
	delete(r.clients, node.ID)
	return worker
}

func (r *workerRegistry) cache(worker *workerConnection) transport.WorkerCacheSummary {
	r.mu.Lock()
	defer r.mu.Unlock()
	return worker.cache
}

func (r *workerRegistry) clearCache(worker *workerConnection) {
	r.mu.Lock()
	defer r.mu.Unlock()
	worker.cache = transport.WorkerCacheSummary{}
}

func (r *workerRegistry) cachedVersion(id string) string {
	r.mu.Lock()
	defer r.mu.Unlock()
	if conn := r.clients[id]; conn != nil {
		return conn.version
	}
	return ""
}

func (r *workerRegistry) workerVersion(node domain.Node, expected *workerConnection) string {
	r.mu.Lock()
	defer r.mu.Unlock()
	if worker := r.clients[node.ID]; worker.matches(node) && (expected == nil || expected == worker) {
		return worker.version
	}
	return ""
}

// Record the probe and reserve the skew event across connection generations.
func (r *workerRegistry) recordProbe(id string, worker *workerConnection, probe transport.WorkerProbe, hubVersion string) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	if worker == nil || r.clients[id] != worker {
		return false
	}
	worker.cache, worker.version = probe.Cache, probe.Version
	version := probe.Version
	if version == "" || version == hubVersion || r.versionSkews[id][version] {
		return false
	}
	if r.versionSkews[id] == nil {
		r.versionSkews[id] = make(map[string]bool)
	}
	r.versionSkews[id][version] = true
	return true
}

func (r *workerRegistry) forgetSkew(id, version string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	delete(r.versionSkews[id], version)
}

// Both SSH slots can be used by either class. When both classes queue,
// hand the next slot to completion work and alternate thereafter.
type bulkQueue struct {
	active                  int
	completion, preparation []chan struct{}
	preferPrep              bool
}

func (r *workerRegistry) acquireBulk(ctx context.Context, nodeID string, completion bool) (func(), error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	r.mu.Lock()
	q := r.bulk[nodeID]
	if q == nil {
		q = &bulkQueue{}
		r.bulk[nodeID] = q
	}
	release := func() {
		r.mu.Lock()
		defer r.mu.Unlock()
		next := &q.completion
		if len(q.completion) == 0 || q.preferPrep && len(q.preparation) > 0 {
			next = &q.preparation
		}
		if len(*next) == 0 {
			q.active--
			if q.active == 0 {
				delete(r.bulk, nodeID)
			}
			return
		}
		q.preferPrep = next == &q.completion && len(q.preparation) > 0
		close((*next)[0])
		*next = (*next)[1:]
	}
	if q.active < 2 {
		q.active++
		r.mu.Unlock()
		return release, nil
	}
	ready := make(chan struct{})
	pending := &q.preparation
	if completion {
		pending = &q.completion
	}
	*pending = append(*pending, ready)
	r.mu.Unlock()
	select {
	case <-ready:
		return release, nil
	case <-ctx.Done():
		r.mu.Lock()
		i := slices.Index(*pending, ready)
		if i >= 0 {
			*pending = slices.Delete(*pending, i, i+1)
		}
		r.mu.Unlock()
		if i < 0 {
			// Cancellation raced a slot handoff.
			release()
		}
		return nil, ctx.Err()
	}
}

func (r *workerRegistry) Close() error {
	var err error
	r.mu.Lock()
	clients := r.clients
	r.clients = nil
	r.mu.Unlock()
	for _, conn := range clients {
		err = errors.Join(err, closeWorker(conn.WorkerRPC))
	}
	return err
}
