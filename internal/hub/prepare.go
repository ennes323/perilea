package hub

import (
	"bufio"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"os"
	"path"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/ennes323/perilea/internal/domain"
	"github.com/ennes323/perilea/internal/scheduler"
	"github.com/ennes323/perilea/internal/syncer"
	"github.com/ennes323/perilea/internal/transport"
)

type prepareKey struct {
	nodeID string
	key    scheduler.AssetKey
}

type assetSource struct {
	env      envSource
	dataset  domain.DatasetSpec
	repoPath string
	artifact domain.RunDep
}

type prepareError struct {
	kind string
	err  error
}

func (e *prepareError) Error() string { return e.kind + ": " + e.err.Error() }
func (e *prepareError) Unwrap() error { return e.err }

type assetResult struct {
	Status           string
	FilesTransferred int64
	BytesTransferred int64
	LinkDest         string
	Warnings         []string
}

type prepareJob struct {
	done   chan struct{}
	result assetResult
	err    error
}

type prepareFailure struct {
	eventKey prepareKey
	err      error
	until    time.Time
	count    int
	blocked  map[string]bool
}

type prepareSlots struct {
	dataset chan struct{}
	env     chan struct{}
	small   chan struct{}
}

type prepareCoordinator struct {
	hub    *Hub
	ctx    context.Context
	cancel context.CancelFunc

	mu       sync.Mutex
	jobs     map[string]map[scheduler.AssetKey]*prepareJob
	slots    map[string]prepareSlots
	failures map[prepareKey]*prepareFailure
	wg       sync.WaitGroup
}

func newPrepareCoordinator(h *Hub) *prepareCoordinator {
	ctx, cancel := context.WithCancel(h.daemonCtx)
	return &prepareCoordinator{
		hub: h, ctx: ctx, cancel: cancel,
		jobs: make(map[string]map[scheduler.AssetKey]*prepareJob), slots: make(map[string]prepareSlots),
		failures: make(map[prepareKey]*prepareFailure),
	}
}

func (c *prepareCoordinator) Start(node domain.Node, key scheduler.AssetKey, src assetSource) {
	_, _ = c.start(node, key, src, false)
}

func (c *prepareCoordinator) Ensure(ctx context.Context, node domain.Node, key scheduler.AssetKey, src assetSource) (assetResult, error) {
	return c.ensure(ctx, node, key, src, true)
}

func (c *prepareCoordinator) EnsureAutomatic(ctx context.Context, node domain.Node, key scheduler.AssetKey, src assetSource) (assetResult, error) {
	return c.ensure(ctx, node, key, src, false)
}

func (c *prepareCoordinator) ensure(ctx context.Context, node domain.Node, key scheduler.AssetKey, src assetSource, explicit bool) (assetResult, error) {
	if err := ctx.Err(); err != nil {
		return assetResult{}, err
	}
	job, backoffErr := c.start(node, key, src, explicit)
	if backoffErr != nil {
		return assetResult{}, backoffErr
	}
	if job == nil {
		return assetResult{}, c.ctx.Err()
	}
	select {
	case <-ctx.Done():
		return assetResult{}, ctx.Err()
	case <-job.done:
		return job.result, job.err
	}
}

// A remote generation is shared by name and digest. A local verification
// applies only to the live directory and selection rules that were checked.
func preparationKey(node domain.Node, key scheduler.AssetKey, src assetSource) prepareKey {
	if node.Mode == domain.NodeModeLocal && key.Kind == scheduler.AssetKindDataset {
		digest := sha256.Sum256(fmt.Appendf(nil, "%q/%#v", key.ID, src.dataset))
		key.ID = fmt.Sprintf("local:%x", digest)
	}
	return prepareKey{node.ID, key}
}

func (c *prepareCoordinator) start(node domain.Node, key scheduler.AssetKey, src assetSource, explicit bool) (*prepareJob, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.ctx.Err() != nil {
		return nil, nil
	}
	k := preparationKey(node, key, src)
	if explicit {
		delete(c.failures, k)
	}
	if job := c.jobs[node.ID][k.key]; job != nil {
		return job, nil
	}
	if failure := c.failures[k]; failure != nil && c.hub.cfg.Clock().Before(failure.until) {
		return nil, failure.err
	}
	slots, ok := c.slots[node.ID]
	if !ok {
		slots = prepareSlots{make(chan struct{}, 1), make(chan struct{}, 1), make(chan struct{}, 2)}
		c.slots[node.ID] = slots
	}
	slot := slots.small
	switch key.Kind {
	case scheduler.AssetKindDataset:
		slot = slots.dataset
	case scheduler.AssetKindEnv:
		slot = slots.env
	}
	job := &prepareJob{done: make(chan struct{})}
	if c.jobs[node.ID] == nil {
		c.jobs[node.ID] = make(map[scheduler.AssetKey]*prepareJob)
	}
	c.jobs[node.ID][k.key] = job
	c.wg.Go(func() {
		select {
		case slot <- struct{}{}:
			job.result, job.err = c.hub.prepareAsset(c.ctx, node, key, src)
			<-slot
		case <-c.ctx.Done():
			job.err = c.ctx.Err()
		}
		c.finish(k, job, prepareKey{node.ID, key})
	})
	return job, nil
}

func (c *prepareCoordinator) finish(key prepareKey, job *prepareJob, eventKey prepareKey) {
	verifyOnly := key != eventKey
	if !verifyOnly && job.err == nil && key.key.Kind == scheduler.AssetKindDataset {
		if err := c.hub.saveDatasetWarnings(key, job.result.Warnings); err != nil {
			slog.Warn("Hub could not cache dataset warnings", "node", key.nodeID, "dataset", key.key.ID, "error", err)
		}
	}
	if c.ctx.Err() == nil && (!verifyOnly || job.err != nil) {
		eventType := "node_asset_ready"
		if job.err != nil {
			eventType = "node_asset_failed"
		}
		if err := c.hub.assetEvent(c.ctx, eventType, domain.Run{}, eventKey, job.err, job.result.Warnings); err != nil && c.ctx.Err() == nil {
			slog.Warn("Hub could not record asset event", "type", eventType, "error", err)
		}
	}
	c.mu.Lock()
	delete(c.jobs[key.nodeID], key.key)
	if len(c.jobs[key.nodeID]) == 0 {
		delete(c.jobs, key.nodeID)
	}
	if job.err == nil {
		delete(c.failures, key)
	} else if c.ctx.Err() == nil {
		count := 1
		if previous := c.failures[key]; previous != nil {
			count = previous.count + 1
		}
		delay := min(30*time.Second<<min(count-1, 5), 10*time.Minute)
		c.failures[key] = &prepareFailure{
			eventKey: eventKey, err: job.err, until: c.hub.cfg.Clock().Add(delay), count: count, blocked: make(map[string]bool),
		}
	}
	c.mu.Unlock()

	if !verifyOnly && c.ctx.Err() == nil {
		c.hub.kick(key.nodeID)
	}
	close(job.done)
}

func (c *prepareCoordinator) Preparing(nodeID string) map[scheduler.AssetKey]bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	jobs := c.jobs[nodeID]
	result := make(map[scheduler.AssetKey]bool, len(jobs))
	for key := range jobs {
		result[key] = true
	}
	return result
}

func (c *prepareCoordinator) reportBlocked(ctx context.Context, run domain.Run, key prepareKey) error {
	c.mu.Lock()
	failure := c.failures[key]
	blocked := failure != nil && c.hub.cfg.Clock().Before(failure.until) && !failure.blocked[run.ID]
	c.mu.Unlock()
	if !blocked {
		return nil
	}
	if err := c.hub.assetEvent(ctx, "run_asset_blocked", run, failure.eventKey, failure.err, nil); err != nil {
		return err
	}
	c.mu.Lock()
	failure.blocked[run.ID] = true
	c.mu.Unlock()
	return nil
}

func (h *Hub) datasetWarningPath(key prepareKey) string {
	// A ready generation can outlive the Hub that prepared it.
	digest := sha256.Sum256(fmt.Appendf(nil, "%q/%q", key.nodeID, key.key.ID))
	return filepath.Join(h.cfg.HubHome, "cache", "manifests", fmt.Sprintf("warnings-%x.json", digest))
}

func (h *Hub) saveDatasetWarnings(key prepareKey, warnings []string) error {
	path := h.datasetWarningPath(key)
	if len(warnings) != 0 {
		return writeHubJSON(path, warnings)
	}
	if err := os.Remove(path); !errors.Is(err, os.ErrNotExist) {
		return err
	}
	return nil
}

func (h *Hub) datasetWarnings(nodeID string, refs []transport.DatasetRef) []string {
	var warnings []string
	for _, ref := range refs {
		key := prepareKey{nodeID, datasetAssetKey(ref.Name, ref.ManifestHash)}
		data, err := os.ReadFile(h.datasetWarningPath(key))
		if errors.Is(err, os.ErrNotExist) {
			continue
		}
		var findings []string
		if err == nil {
			err = json.Unmarshal(data, &findings)
		}
		if err != nil {
			slog.Warn("Hub could not read dataset warnings", "node", nodeID, "dataset", ref.Name, "error", err)
			continue
		}
		warnings = append(warnings, findings...)
	}
	return warnings
}

func (c *prepareCoordinator) Close() {
	c.mu.Lock()
	c.cancel()
	c.mu.Unlock()
	c.wg.Wait()
}

func datasetAssetKey(name, hash string) scheduler.AssetKey {
	return scheduler.AssetKey{Kind: scheduler.AssetKindDataset, ID: name + "@" + hash}
}

type envSource struct {
	tree string
	spec domain.EnvSpec
}

func (h *Hub) readEnvFiles(ctx context.Context, src envSource) (domain.EnvFiles, error) {
	files := domain.EnvFiles{Python: src.spec.Python}
	for _, file := range []struct {
		name string
		dst  *string
	}{{"pyproject.toml", &files.PyProject}, {"uv.lock", &files.UVLock}, {".python-version", &files.PythonVersion}} {
		data, err := h.git.ReadTreeFile(ctx, src.tree, path.Join(src.spec.ProjectPath, file.name), 16<<20)
		if file.name == ".python-version" && errors.Is(err, domain.ErrNotFound) {
			continue
		}
		if err != nil {
			return domain.EnvFiles{}, &prepareError{kind: "env_files", err: err}
		}
		*file.dst = string(data)
	}
	return files, nil
}

func (h *Hub) envAssetKey(ctx context.Context, src envSource) (scheduler.AssetKey, error) {
	h.envHashMu.Lock()
	hash := h.envHashCache[src]
	h.envHashMu.Unlock()
	var err error
	if hash == "" {
		var files domain.EnvFiles
		files, err = h.readEnvFiles(ctx, src)
		if err != nil {
			// Keep a stable preparation key so missing files produce a job failure and backoff.
			hash = fmt.Sprintf("env_files-%x", sha256.Sum256(fmt.Appendf(nil, "%q/%q/%q", src.tree, src.spec.ProjectPath, src.spec.Python)))
		} else {
			hash = files.Hash()
			h.envHashMu.Lock()
			if len(h.envHashCache) >= 128 {
				clear(h.envHashCache)
			}
			h.envHashCache[src] = hash
			h.envHashMu.Unlock()
		}
	}
	return scheduler.AssetKey{Kind: scheduler.AssetKindEnv, ID: hash}, err
}

// A local Worker reads the live directory. Verify the saved generation without
// publishing a cache entry or reserving resources for a blocked run.
func (h *Hub) verifyLocalDatasets(ctx context.Context, node domain.Node, run domain.Run, meta runMetadata) (bool, error) {
	for _, name := range slices.Sorted(maps.Keys(run.DatasetManifests)) {
		key := datasetAssetKey(name, run.DatasetManifests[name])
		spec := domain.DatasetSpec{Name: name, Path: meta.Spec.DataDirs[name]}
		for _, ds := range meta.Datasets {
			if ds.Name == name {
				spec = ds
				break
			}
		}
		src := assetSource{dataset: spec}
		if _, err := h.prep.EnsureAutomatic(ctx, node, key, src); err != nil {
			if ctx.Err() != nil {
				return false, ctx.Err()
			}
			return false, h.prep.reportBlocked(ctx, run, preparationKey(node, key, src))
		}
	}
	return true, nil
}

func (h *Hub) prepareAsset(ctx context.Context, node domain.Node, key scheduler.AssetKey, src assetSource) (assetResult, error) {
	if err := ctx.Err(); err != nil {
		return assetResult{}, err
	}
	if node.Mode == domain.NodeModeLocal && key.Kind == scheduler.AssetKindDataset {
		binding, _, err := h.bindDataset(ctx, src.dataset)
		if err != nil {
			return assetResult{}, &prepareError{kind: "dataset_drift", err: err}
		}
		if datasetAssetKey(binding.Name, binding.ManifestHash) != key {
			return assetResult{}, &prepareError{kind: "dataset_drift", err: fmt.Errorf("expected %s, got %s", key.ID, binding.ManifestHash)}
		}
		return assetResult{}, nil
	}
	worker, err := h.workerFor(ctx, node)
	if err != nil {
		return assetResult{}, err
	}
	switch key.Kind {
	case scheduler.AssetKindTree:
		err = h.uploadTree(ctx, node, key.ID)
	case scheduler.AssetKindBlob:
		err = h.uploadBlob(ctx, node, key.ID)
	case scheduler.AssetKindArtifact:
		if h.workerVersion(node, worker) == "" {
			return assetResult{}, unsupportedAsset(node, key)
		}
		var sourcePath string
		sourcePath, err = h.relayArtifact(ctx, src.artifact)
		if err == nil {
			err = h.uploadBlobPath(ctx, node, key.ID, sourcePath)
		}
	case scheduler.AssetKindEnv, scheduler.AssetKindDataset:
		ar, ok := worker.WorkerRPC.(assetRPC)
		if !ok {
			return assetResult{}, fmt.Errorf("worker %s has no asset RPCs", node.Name)
		}
		if h.workerVersion(node, worker) == "" {
			return assetResult{}, unsupportedAsset(node, key)
		}
		if key.Kind == scheduler.AssetKindEnv {
			return h.prepareEnv(ctx, node, worker, ar, key.ID, src.env)
		}
		return h.prepareDataset(ctx, node, worker, ar, key.ID, src)
	default:
		return assetResult{}, fmt.Errorf("unsupported asset kind %q", key.Kind)
	}
	return assetResult{}, err
}

func unsupportedAsset(node domain.Node, key scheduler.AssetKey) error {
	return fmt.Errorf("%w: worker %s has no version for %s %s", domain.ErrPrecondition, node.Name, key.Kind, key.ID)
}

func (h *Hub) prepareEnv(ctx context.Context, node domain.Node, worker *workerConnection, ar assetRPC, hash string, src envSource) (assetResult, error) {
	files, err := h.readEnvFiles(ctx, src)
	if err != nil {
		return assetResult{}, err
	}
	ctx, cancel := context.WithTimeout(ctx, 60*time.Minute)
	defer cancel()
	status, err := ar.PrepareEnv(ctx, hash, transport.PrepareEnvRequest{Files: files})
	polling := false
	for delay := 150 * time.Millisecond; ; delay = min(delay*2, 2*time.Second) {
		if err != nil {
			h.workerRPCFailed(ctx, node, worker, err)
			return assetResult{}, err
		}
		switch status.State {
		case transport.AssetStateReady:
			if polling {
				return assetResult{Status: "built"}, nil
			}
			return assetResult{Status: "ready"}, nil
		case transport.AssetStateFailed:
			return assetResult{}, fmt.Errorf("env %s: %s: %s", hash, status.ErrorKind, status.Error)
		case transport.AssetStateBuilding:
		default:
			return assetResult{}, fmt.Errorf("env %s: unexpected state %q", hash, status.State)
		}
		if err := waitForAssetPoll(ctx, delay); err != nil {
			return assetResult{}, err
		}
		polling = true
		status, err = ar.EnvStatus(ctx, hash)
	}
}

func waitForAssetPoll(ctx context.Context, delay time.Duration) error {
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

func (h *Hub) bindDataset(ctx context.Context, spec domain.DatasetSpec) (syncer.BindResult, syncer.Manifest, error) {
	if err := ctx.Err(); err != nil {
		return syncer.BindResult{}, syncer.Manifest{}, err
	}
	key, err := json.Marshal(spec)
	if err != nil {
		return syncer.BindResult{}, syncer.Manifest{}, err
	}
	type datasetBinding struct {
		binding  syncer.BindResult
		manifest syncer.Manifest
	}
	// Share overlapping reads under the Hub's lifetime context so a cancelled
	// request cannot fail concurrent submissions or trigger false dataset_drift
	// backoff on queued local runs. Only overlap is shared: each later call
	// rechecks the source generation and metadata.
	ch := h.datasetBinds.DoChan(string(key), func() (any, error) {
		read := h.readDataset
		if h.readDatasetFn != nil {
			read = h.readDatasetFn
		}
		binding, manifest, err := read(h.daemonCtx, spec)
		return datasetBinding{binding, manifest}, err
	})
	select {
	case res := <-ch:
		if res.Err != nil {
			return syncer.BindResult{}, syncer.Manifest{}, res.Err
		}
		result := res.Val.(datasetBinding)
		return result.binding, result.manifest, nil
	case <-ctx.Done():
		return syncer.BindResult{}, syncer.Manifest{}, ctx.Err()
	}
}

func (h *Hub) readDataset(ctx context.Context, spec domain.DatasetSpec) (syncer.BindResult, syncer.Manifest, error) {
	root, err := filepath.Abs(spec.Path)
	if err != nil {
		return syncer.BindResult{}, syncer.Manifest{}, err
	}
	cachePath := filepath.Join(h.cfg.HubHome, "cache", "manifests", fmt.Sprintf("%x.json", sha256.Sum256([]byte(root))))
	cache, err := syncer.OpenHashCache(cachePath, syncer.HashCacheKeyPath)
	if err != nil {
		return syncer.BindResult{}, syncer.Manifest{}, err
	}
	binding, manifest, err := syncer.BindDataset(ctx, spec, cache)
	if err == nil {
		binding.Path = root
		if spec.ManifestPath == "" {
			err = cache.Save()
		}
	}
	return binding, manifest, err
}

func (h *Hub) scanDatasetMeta(ctx context.Context, spec domain.DatasetSpec, repoPath string, binding syncer.BindResult, manifest syncer.Manifest) ([]string, error) {
	resolved, err := filepath.EvalSymlinks(spec.Path)
	if err != nil {
		return nil, err
	}
	resolved, err = filepath.Abs(resolved)
	if err != nil {
		return nil, err
	}
	var needles []string
	for _, needle := range []string{spec.Path, resolved, repoPath, h.cfg.HubHome} {
		if needle != "" && !slices.Contains(needles, needle) {
			needles = append(needles, needle)
		}
	}
	findings, err := syncer.ScanDatasetMeta(ctx, binding.Path, manifest.Entries, needles)
	if err != nil {
		return nil, err
	}
	var warnings []string
	for _, finding := range findings {
		location := finding.RelPath
		if finding.Line > 0 {
			location = fmt.Sprintf("%s:%d", location, finding.Line)
		}
		warnings = append(warnings, fmt.Sprintf("dataset %q metadata %s: %s %q", spec.Name, location, finding.Kind, finding.Needle))
	}
	return warnings, nil
}

func datasetManifestPath(spec domain.DatasetSpec, manifest syncer.Manifest) (string, error) {
	if spec.ManifestPath == "" {
		return "", nil
	}
	rel := spec.ManifestPath
	if filepath.IsAbs(rel) {
		root, err := filepath.Abs(spec.Path)
		if err != nil {
			return "", err
		}
		rel, err = filepath.Rel(root, rel)
		if err != nil {
			return "", err
		}
	}
	rel = filepath.ToSlash(filepath.Clean(rel))
	if !filepath.IsLocal(rel) || rel == "." {
		return "", &prepareError{kind: "manifest_outside_dataset", err: fmt.Errorf("manifest %q is outside dataset %q", spec.ManifestPath, spec.Path)}
	}
	i, ok := slices.BinarySearchFunc(manifest.Entries, rel, func(entry syncer.ManifestEntry, path string) int { return strings.Compare(entry.RelPath, path) })
	if !ok || manifest.Entries[i].Symlink {
		return "", fmt.Errorf("dataset manifest %q must be a regular file included in the transfer", rel)
	}
	return rel, nil
}

func (h *Hub) prepareDataset(ctx context.Context, node domain.Node, worker *workerConnection, ar assetRPC, id string, src assetSource) (assetResult, error) {
	spec := src.dataset
	name, wantedHash, _ := strings.Cut(id, "@")
	if name != spec.Name || !domain.ValidAssetName(name) {
		return assetResult{}, fmt.Errorf("invalid dataset source for %q", id)
	}
	binding, manifest, err := h.bindDataset(ctx, spec)
	if err != nil {
		return assetResult{}, err
	}
	if wantedHash != "" && binding.ManifestHash != wantedHash {
		return assetResult{}, &prepareError{kind: "dataset_drift", err: fmt.Errorf("dataset %q expected %s, got %s", name, wantedHash, binding.ManifestHash)}
	}
	relManifest, err := datasetManifestPath(spec, manifest)
	if err != nil {
		return assetResult{}, err
	}
	warnings, err := h.scanDatasetMeta(ctx, spec, src.repoPath, binding, manifest)
	if err != nil {
		return assetResult{}, err
	}
	result := assetResult{Warnings: warnings}
	hash := binding.ManifestHash
	status, err := ar.PrepareDataset(ctx, name, hash)
	if err != nil {
		h.workerRPCFailed(ctx, node, worker, err)
		return result, err
	}
	result.LinkDest = status.LinkDest
	switch status.State {
	case transport.AssetStateReady:
		result.Status = "present"
		return result, nil
	case transport.AssetStateFailed:
		return result, fmt.Errorf("dataset %s: %s: %s", name, status.ErrorKind, status.Error)
	case transport.AssetStateStaging:
		list, err := os.CreateTemp(filepath.Join(h.cfg.HubHome, "tmp"), "files-from-*")
		if err != nil {
			return result, err
		}
		defer os.Remove(list.Name())
		w := bufio.NewWriter(list)
		for _, entry := range manifest.Entries {
			if strings.ContainsAny(entry.RelPath, "\r\n") {
				_ = list.Close()
				return result, fmt.Errorf("dataset %q path %q contains a line break", name, entry.RelPath)
			}
			if _, err := fmt.Fprintln(w, "./"+entry.RelPath); err != nil {
				_ = list.Close()
				return result, err
			}
		}
		if err := errors.Join(w.Flush(), list.Close()); err != nil {
			return result, err
		}
		release, err := h.acquireBulk(ctx, node.ID, false)
		if err != nil {
			return result, err
		}
		stats, err := h.cfg.RsyncPush(ctx, syncer.RsyncJob{
			SourceDir: binding.Path, FilesFrom: list.Name(), Target: node.SSHTarget,
			DestDir: status.StagingPath, LinkDest: status.LinkDest,
			RemoteShell: append([]string{"ssh"}, transport.SSHOptionArgs()...),
			LockFile:    filepath.Join(h.cfg.HubHome, "locks", "sync-"+node.ID+"-"+name+".lock"),
		})
		release()
		if err != nil {
			return result, err
		}
		result.FilesTransferred, result.BytesTransferred = stats.FilesTransferred, stats.BytesTransferred
	case transport.AssetStateVerifying:
		// The Worker already has the files. Resume polling below.
	default:
		return result, fmt.Errorf("prepare dataset %s: unexpected state %q", name, status.State)
	}

	req := transport.CommitDatasetRequest{
		ManifestPath: relManifest, FileCount: int64(len(manifest.Entries)), TotalBytes: manifest.TotalBytes,
	}
	delays := [...]time.Duration{100 * time.Millisecond, 200 * time.Millisecond, 500 * time.Millisecond, time.Second, 2 * time.Second}
	for attempt := 0; ; attempt++ {
		delay := delays[min(attempt, len(delays)-1)]
		status, err = ar.CommitDataset(ctx, name, hash, req)
		if err != nil {
			h.workerRPCFailed(ctx, node, worker, err)
			return result, err
		}
		switch status.State {
		case transport.AssetStateReady:
			result.Status = "synced"
			return result, nil
		case transport.AssetStateFailed:
			return result, fmt.Errorf("dataset %s: %s: %s", name, status.ErrorKind, status.Error)
		case transport.AssetStateVerifying:
		default:
			return result, fmt.Errorf("commit dataset %s: unexpected state %q", name, status.State)
		}
		if err := waitForAssetPoll(ctx, delay); err != nil {
			return result, err
		}
	}
}

func (h *Hub) bindRunInputs(ctx context.Context, cfg domain.ExperimentConfig) (domain.RunInputs, error) {
	return h.resolveRunInputs(ctx, cfg, false)
}

func (h *Hub) resolveRunInputs(ctx context.Context, cfg domain.ExperimentConfig, dryRun bool) (domain.RunInputs, error) {
	if err := domain.ValidateDatasetNames(cfg.Datasets); err != nil {
		return domain.RunInputs{}, err
	}
	inputs := domain.RunInputs{
		DataDirs:          make(map[string]string, len(cfg.Datasets)),
		DatasetManifests:  make(map[string]string, len(cfg.Datasets)),
		BaseWeightsSHA256: make(map[string]string, len(cfg.BaseWeights)),
	}
	for _, dataset := range cfg.Datasets {
		binding, _, err := h.bindDataset(ctx, dataset)
		if err != nil {
			return domain.RunInputs{}, err
		}
		inputs.DataDirs[binding.Name] = binding.Path
		inputs.DatasetManifests[binding.Name] = binding.ManifestHash
		if binding.DriftWarning != "" {
			inputs.Warnings = append(inputs.Warnings, binding.DriftWarning)
		}
	}
	for _, weight := range cfg.BaseWeights {
		digest, err := h.resolveWeight(ctx, weight, dryRun)
		if err != nil {
			return domain.RunInputs{}, fmt.Errorf("base weight %q: %w", weight.Name, err)
		}
		inputs.BaseWeightsSHA256[weight.Name] = digest
	}
	return inputs, nil
}

func (h *Hub) resolveWeight(ctx context.Context, weight domain.BaseWeightSpec, dryRun bool) (string, error) {
	if weight.SHA256 == "" && !dryRun {
		digest, _, _, err := h.blobs.PutFile(ctx, weight.Path)
		return digest, err
	}
	if weight.Path == "" {
		if _, ok := h.blobs.Path(weight.SHA256); ok {
			return weight.SHA256, nil
		}
		return "", fmt.Errorf("%w: blob %s", domain.ErrNotFound, weight.SHA256)
	}
	digest, _, err := syncer.HashFile(weight.Path)
	if err != nil {
		return "", err
	}
	if weight.SHA256 != "" && digest != weight.SHA256 {
		return "", fmt.Errorf("%w: expected SHA-256 %s, got %s", domain.ErrInvalidArgument, weight.SHA256, digest)
	}
	if _, ok := h.blobs.Path(digest); !dryRun && !ok {
		file, err := os.Open(weight.Path)
		if err != nil {
			return "", err
		}
		defer file.Close()
		if _, err := h.blobs.Put(ctx, digest, file); err != nil {
			return "", err
		}
	}
	return digest, nil
}

func (h *Hub) uploadRunAssets(ctx context.Context, worker *workerConnection, node domain.Node, codeTreeHash string, baseWeights []transport.BlobRef) error {
	worker.uploadMu.Lock()
	defer worker.uploadMu.Unlock()
	if worker.uploaded == nil {
		worker.uploaded = make(map[string]bool)
	}
	cache := h.registry.cache(worker)
	if !worker.uploaded[codeTreeHash] && !slices.Contains(cache.TreeHashes, codeTreeHash) {
		if err := h.uploadTree(ctx, node, codeTreeHash); err != nil {
			return err
		}
		worker.uploaded[codeTreeHash] = true
	}
	for _, weight := range baseWeights {
		if slices.Contains(cache.BlobHashes, weight.SHA256) || worker.uploaded[weight.SHA256] {
			continue
		}
		if err := h.uploadBlob(ctx, node, weight.SHA256); err != nil {
			return err
		}
		worker.uploaded[weight.SHA256] = true
	}
	return nil
}

func (h *Hub) uploadTree(ctx context.Context, node domain.Node, hash string) error {
	err := h.bulkTransfer(ctx, node, false, func(ctx context.Context, worker *workerConnection, progress func()) error {
		return streamPipe(ctx, func(ctx context.Context, dst io.Writer) error {
			return h.git.ExportTreeTar(ctx, hash, dst)
		}, func(src io.Reader) error {
			return worker.UploadTreeTar(ctx, hash, transferReader{src, progress})
		})
	})
	if err != nil {
		return fmt.Errorf("upload tree %s: %w", hash, err)
	}
	return nil
}

func (h *Hub) uploadBlob(ctx context.Context, node domain.Node, sha string) error {
	path, ok := h.blobs.Path(sha)
	if !ok {
		return fmt.Errorf("%w: cached blob %s", domain.ErrNotFound, sha)
	}
	return h.uploadBlobPath(ctx, node, sha, path)
}

func (h *Hub) uploadBlobPath(ctx context.Context, node domain.Node, sha, path string) error {
	file, err := os.Open(path)
	if err != nil {
		return err
	}
	defer file.Close()
	err = h.bulkTransfer(ctx, node, false, func(ctx context.Context, worker *workerConnection, progress func()) error {
		return worker.UploadBlob(ctx, sha, transferReader{file, progress})
	})
	if err != nil {
		return fmt.Errorf("upload blob %s: %w", sha, err)
	}
	return nil
}

// runAssetSources uses the inputs recorded at submit, including the desired dataset generation.
func (h *Hub) runAssetSources(ctx context.Context, run domain.Run, meta runMetadata, deps []domain.RunDep) (map[scheduler.AssetKey]assetSource, error) {
	sources := make(map[scheduler.AssetKey]assetSource)
	if run.CodeTreeHash != "" {
		sources[scheduler.AssetKey{Kind: scheduler.AssetKindTree, ID: run.CodeTreeHash}] = assetSource{}
	}
	for _, hash := range run.BaseWeightsSHA256 {
		sources[scheduler.AssetKey{Kind: scheduler.AssetKindBlob, ID: hash}] = assetSource{}
	}
	if meta.EnvSpec != nil && meta.EnvSpec.ProjectPath != "" {
		src := envSource{tree: run.CodeTreeHash, spec: *meta.EnvSpec}
		key, _ := h.envAssetKey(ctx, src)
		sources[key] = assetSource{env: src}
	}
	if len(run.DatasetManifests) > 0 {
		exp, err := h.store.GetExperimentByID(ctx, run.ExperimentID)
		if err != nil {
			return nil, err
		}
		for name, hash := range run.DatasetManifests {
			src := assetSource{repoPath: exp.RepoPath}
			for _, spec := range meta.Datasets {
				if spec.Name == name {
					src.dataset = spec
					break
				}
			}
			sources[datasetAssetKey(name, hash)] = src
		}
	}
	for _, dep := range deps {
		if dep.ArtifactSHA256 != "" {
			sources[scheduler.AssetKey{Kind: scheduler.AssetKindArtifact, ID: dep.ArtifactSHA256}] = assetSource{artifact: dep}
		}
	}
	return sources, nil
}

func orderedAssetKeys(sources map[scheduler.AssetKey]assetSource) []scheduler.AssetKey {
	keys := slices.Collect(maps.Keys(sources))
	slices.SortFunc(keys, func(a, b scheduler.AssetKey) int {
		if a.Kind != b.Kind {
			return strings.Compare(string(a.Kind), string(b.Kind))
		}
		return strings.Compare(a.ID, b.ID)
	})
	return keys
}

type relayContext struct {
	ctx     context.Context
	cancel  context.CancelFunc
	waiters int
}

func (h *Hub) relayArtifact(ctx context.Context, dep domain.RunDep) (string, error) {
	if err := ctx.Err(); err != nil {
		return "", err
	}
	sha := dep.ArtifactSHA256
	h.relayMu.Lock()
	flight := h.relayContexts[sha]
	if flight == nil {
		shared, cancel := context.WithCancel(h.daemonCtx)
		flight = &relayContext{ctx: shared, cancel: cancel}
		h.relayContexts[sha] = flight
	}
	flight.waiters++
	result := h.relays.DoChan(sha, func() (any, error) {
		h.relayMu.Lock()
		if err := flight.ctx.Err(); err != nil {
			h.relayMu.Unlock()
			return "", err
		}
		h.relayWG.Add(1)
		h.relayMu.Unlock()
		defer h.relayWG.Done()
		return h.fetchRelay(flight.ctx, dep)
	})
	h.relayMu.Unlock()
	defer func() {
		h.relayMu.Lock()
		defer h.relayMu.Unlock()
		flight.waiters--
		if flight.waiters == 0 {
			h.relays.Forget(sha)
			delete(h.relayContexts, sha)
			flight.cancel()
		}
	}()
	select {
	case <-ctx.Done():
		return "", ctx.Err()
	case r := <-result:
		if r.Err != nil {
			return "", r.Err
		}
		return r.Val.(string), nil
	}
}

func (h *Hub) fetchRelay(ctx context.Context, dep domain.RunDep) (string, error) {
	locations, err := h.store.ListArtifactLocationsBySHA(ctx, dep.ArtifactSHA256)
	if err != nil {
		return "", err
	}
	for _, loc := range locations {
		if loc.State == domain.ArtifactLocationStatePresent && loc.LocationKind == domain.ArtifactLocationKindHub {
			if info, err := os.Stat(loc.AbsPath); err == nil && info.Mode().IsRegular() {
				return loc.AbsPath, nil
			}
		}
	}
	if name, ok := h.blobs.Path(dep.ArtifactSHA256); ok {
		return name, nil
	}

	var cached string
	err = streamPipe(ctx, func(ctx context.Context, dst io.Writer) error {
		return h.FetchArtifact(ctx, dep.DependsOnRunID, dep.ArtifactName, dst)
	}, func(src io.Reader) error {
		var err error
		cached, err = h.blobs.Put(ctx, dep.ArtifactSHA256, src)
		return err
	})
	return cached, err
}

// A single producer and consumer share a bounded ring. The consumer drains
// buffered bytes before seeing the producer's EOF or error.
type transferPipe struct {
	changed    *sync.Cond
	data       []byte
	head, used int
	closed     bool
	err        error
}

func (p *transferPipe) Read(dst []byte) (int, error) {
	p.changed.L.Lock()
	defer p.changed.L.Unlock()
	for p.used == 0 && p.err == nil && !p.closed {
		p.changed.Wait()
	}
	if p.closed {
		return 0, io.ErrClosedPipe
	}
	if p.used == 0 {
		return 0, p.err
	}
	n := copy(dst, p.data[p.head:p.head+min(p.used, len(p.data)-p.head)])
	p.head = (p.head + n) % len(p.data)
	p.used -= n
	p.changed.Signal()
	return n, nil
}

func (p *transferPipe) Write(src []byte) (int, error) {
	p.changed.L.Lock()
	defer p.changed.L.Unlock()
	written := 0
	for written < len(src) {
		for p.used == len(p.data) && !p.closed {
			p.changed.Wait()
		}
		if p.closed {
			return written, io.ErrClosedPipe
		}
		tail := (p.head + p.used) % len(p.data)
		n := copy(p.data[tail:tail+min(len(p.data)-tail, len(p.data)-p.used)], src[written:])
		written += n
		p.used += n
		p.changed.Signal()
	}
	return written, nil
}

func streamPipe(ctx context.Context, produce func(context.Context, io.Writer) error, consume func(io.Reader) error) error {
	p := &transferPipe{data: make([]byte, 2<<20), changed: sync.NewCond(&sync.Mutex{})}
	producerCtx, cancel := context.WithCancel(ctx)
	closeReader := func() {
		p.changed.L.Lock()
		p.closed = true
		p.changed.Broadcast()
		p.changed.L.Unlock()
	}
	stop := context.AfterFunc(ctx, closeReader)
	done := make(chan error, 1)
	go func() {
		err := produce(producerCtx, p)
		p.changed.L.Lock()
		p.err = err
		if err == nil {
			p.err = io.EOF
		}
		p.changed.Broadcast()
		p.changed.L.Unlock()
		done <- err
	}()
	err := consume(p)
	stop()
	closeReader()
	cancel()
	produceErr := <-done
	if ctx.Err() != nil {
		return errors.Join(ctx.Err(), err, produceErr)
	}
	if err == nil && (errors.Is(produceErr, io.ErrClosedPipe) || errors.Is(produceErr, context.Canceled)) {
		// A content-addressed destination may already have the asset.
		return nil
	}
	return errors.Join(err, produceErr)
}
