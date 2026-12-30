package worker

import (
	"bytes"
	"context"
	"encoding/csv"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"golang.org/x/sync/singleflight"

	"github.com/ennes323/perilea/internal/domain"
	"github.com/ennes323/perilea/internal/syncer"
	"github.com/ennes323/perilea/internal/transport"
)

type SystemProber interface {
	ProbeHost(ctx context.Context) transport.HostResources
	ProbeGPUs(ctx context.Context) []transport.GPUInfo
}

type systemProber struct {
	workRoot string
	gpus     singleflight.Group
}

func (p *systemProber) ProbeHost(ctx context.Context) transport.HostResources {
	host := transport.HostResources{}
	var fs syscall.Statfs_t
	if err := syscall.Statfs(p.workRoot, &fs); err == nil {
		host.DiskAvailGiB = float64(fs.Bavail) * float64(fs.Bsize) / (1 << 30)
	}

	host.RAMAvailMiB, host.RAMTotalMiB, host.RAMAvailKnown = hostRAM(ctx)
	return host
}

// ProbeGPUs shares one query between concurrent callers. It keeps no result, so each later call
// sees the current driver.
func (p *systemProber) ProbeGPUs(ctx context.Context) []transport.GPUInfo {
	shared := p.gpus.DoChan("", func() (any, error) {
		// One caller that gives up must not fail the others. The timeout still bounds nvidia-smi.
		ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
		defer cancel()
		return queryGPUs(ctx), nil
	})
	select {
	case result := <-shared:
		gpus, _ := result.Val.([]transport.GPUInfo)
		return gpus
	case <-ctx.Done():
		return nil
	}
}

// queryGPUs reports no GPUs when either query fails.
func queryGPUs(ctx context.Context) []transport.GPUInfo {
	var apps [][]string
	var appsErr error
	var appsQuery sync.WaitGroup
	appsQuery.Go(func() { apps, appsErr = nvidiaQuery(ctx, "--query-compute-apps=gpu_uuid,pid") })
	gpus, err := nvidiaQuery(ctx, "--query-gpu=index,uuid,name,utilization.gpu,memory.used,memory.total")
	appsQuery.Wait()
	if err != nil || appsErr != nil {
		return nil
	}
	var result []transport.GPUInfo
	for _, row := range gpus {
		if len(row) != 6 {
			continue
		}
		index, err := strconv.Atoi(strings.TrimSpace(row[0]))
		if err != nil {
			continue
		}
		util, _ := strconv.Atoi(strings.TrimSpace(row[3]))
		used, _ := strconv.ParseInt(strings.TrimSpace(row[4]), 10, 64)
		total, _ := strconv.ParseInt(strings.TrimSpace(row[5]), 10, 64)
		result = append(result, transport.GPUInfo{
			Index: index, UUID: strings.TrimSpace(row[1]), Name: strings.TrimSpace(row[2]),
			UtilPercent: util, VRAMUsedMiB: used, VRAMTotalMiB: total,
		})
	}
	pids := make(map[string][]int)
	for _, row := range apps {
		if len(row) != 2 {
			continue
		}
		if pid, err := strconv.Atoi(strings.TrimSpace(row[1])); err == nil && pid > 0 {
			uuid := strings.TrimSpace(row[0])
			pids[uuid] = append(pids[uuid], pid)
		}
	}
	for i := range result {
		ids := pids[result[i].UUID]
		slices.Sort(ids)
		result[i].ExternalComputePIDs = slices.Compact(ids)
	}
	return result
}

func nvidiaQuery(ctx context.Context, query string) ([][]string, error) {
	cmd := exec.CommandContext(ctx, "nvidia-smi", query, "--format=csv,noheader,nounits")
	cmd.WaitDelay = 100 * time.Millisecond
	data, err := cmd.Output()
	if err != nil {
		return nil, err
	}
	reader := csv.NewReader(strings.NewReader(string(data)))
	reader.FieldsPerRecord = -1
	reader.TrimLeadingSpace = true
	return reader.ReadAll()
}

func (w *Worker) Probe(ctx context.Context) (transport.WorkerProbe, error) {
	probe := transport.WorkerProbe{NodeInstanceID: w.instanceID, ProbedAt: time.Now().UTC(), Version: w.version}
	// A workload can first use a GPU only after its group is published.
	// Sample the driver before listing runs so a concurrent launch is included.
	var err error
	var gpus []transport.GPUInfo
	var probes sync.WaitGroup
	probes.Go(func() { probe.Host = w.prober.ProbeHost(ctx) })
	probes.Go(func() { gpus = w.prober.ProbeGPUs(ctx) })
	probe.Cache, err = w.cacheSummary()
	probe.Tools = w.cachedTools(ctx)
	probes.Wait()
	if err != nil {
		return probe, err
	}
	ids, err := w.runIDs()
	if err != nil {
		return probe, err
	}
	present := make(map[string]bool, len(ids))
	for _, id := range ids {
		present[id] = true
	}
	w.terminals.prune(present)
	w.logTails.prune(present)
	w.outputCache.prune(present)
	activeGroups := make(map[int]bool)
	// Share one bounded output-scan wait budget across all runs in a single Probe RPC
	// so K concurrent large-output scans never multiply into K * 150ms probe latency.
	scanWaitDeadline := time.Now().Add(probeOutputWaitMax)
	if dl, ok := ctx.Deadline(); ok {
		rem := time.Until(dl)
		if rem <= 40*time.Millisecond {
			scanWaitDeadline = time.Now()
		} else if capDL := time.Now().Add(rem / 3); capDL.Before(scanWaitDeadline) {
			scanWaitDeadline = capDL
		}
	}
	// Run IDs are time-ordered ULIDs. Admit recent exits first on a cold
	// Worker, without changing the order of reports on the wire.
	slices.Reverse(ids)
	for _, id := range ids {
		if err := ctx.Err(); err != nil {
			return probe, err
		}
		report, err := w.probeRun(ctx, id, probe.ProbedAt, scanWaitDeadline)
		if err != nil {
			if ctx.Err() != nil {
				return probe, ctx.Err()
			}
			// Isolate missing or corrupt individual run directories from node health.
			continue
		}
		if !report.Status.IsTerminal() && report.PGID > 0 {
			activeGroups[report.PGID] = true
		}
		probe.Runs = append(probe.Runs, report)
	}
	slices.Reverse(probe.Runs)
	for _, gpu := range gpus {
		external := make([]int, 0, len(gpu.ExternalComputePIDs))
		for _, pid := range gpu.ExternalComputePIDs {
			// The driver can report host PIDs outside the Worker's PID
			// namespace. Only a known managed group clears occupancy.
			pgid, err := syscall.Getpgid(pid)
			if err != nil || !activeGroups[pgid] {
				external = append(external, pid)
			}
		}
		gpu.ExternalComputePIDs = external
		probe.GPUs = append(probe.GPUs, gpu)
	}
	return probe, ctx.Err()
}

func (w *Worker) cacheSummary() (cache transport.WorkerCacheSummary, err error) {
	if cache.TreeHashes, err = w.trees.ListTrees(); err != nil {
		return cache, err
	}
	if cache.BlobHashes, err = w.blobs.List(); err != nil {
		return cache, err
	}
	if cache.EnvHashes, err = w.envs.List(); err != nil {
		return cache, err
	}
	datasets, err := w.datasets.List()
	if err != nil {
		return cache, err
	}
	for _, generation := range datasets {
		cache.Datasets = append(cache.Datasets, transport.DatasetRef{
			Name: generation.Name, ManifestHash: generation.ManifestHash,
		})
	}
	return cache, nil
}

func (w *Worker) cachedTools(ctx context.Context) *transport.WorkerToolsInfo {
	w.toolsMu.Lock()
	defer w.toolsMu.Unlock()
	tools := w.tools
	if (tools.UVVersion == "" || tools.RsyncVersion == "") &&
		ctx.Err() == nil && time.Since(w.toolsCheckedAt) >= time.Minute {
		w.toolsCheckedAt = time.Now()
		w.goTracked(func() {
			uv, rsync := syncer.ToolVersions(w.lifeCtx)
			w.toolsMu.Lock()
			defer w.toolsMu.Unlock()
			if uv != "" {
				w.tools.UVVersion = uv
			}
			if rsync != "" {
				w.tools.RsyncVersion = rsync
			}
		})
	}
	return &tools
}

func (p processTable) detectShimLost(dir string, state RunStateFile, exit *RunExitFile) (RunStateFile, *RunExitFile, error) {
	if exit != nil || state.Status.IsTerminal() || (state.ShimPID <= 0 && state.Status != domain.RunStatusPreparing) {
		return state, exit, nil
	}
	lease, err := lockRun(dir)
	if errors.Is(err, syscall.EWOULDBLOCK) {
		return state, exit, nil
	}
	if err != nil {
		return state, exit, err
	}
	defer lease.Close()
	// Older shims have no lease. Check them before the last read, so a
	// shim that wrote an exit just before it disappeared wins the race.
	if live, err := p.liveShim(dir, state.ShimPID); err != nil || live {
		return state, nil, nil
	}
	if live, err := p.liveWorkloadGroup(dir, state); err != nil || live {
		return state, nil, nil
	}
	previous := state
	state, exit, err = readRun(dir, state.RunID)
	if err != nil || exit != nil || state.Status.IsTerminal() || state.StateSeq != previous.StateSeq ||
		state.ShimPID != previous.ShimPID || state.PID != previous.PID || state.PGID != previous.PGID {
		return state, exit, err
	}
	// A published helper may have execed even if the shim died before
	// confirming running. Only a launch without an identity proves non-execution.
	if state.Status == domain.RunStatusPreparing && state.PID == 0 {
		failure := RunExitFile{RunID: state.RunID, ExitCode: -1, EndedAt: time.Now().UTC(), FailureReason: "shim did not publish workload state"}
		if err := publishRunExit(dir, state, failure, 0); err != nil {
			// The exit may have won publication even if the state write failed.
			current, recorded, readErr := readRun(dir, state.RunID)
			if recorded != nil || readErr != nil {
				return current, recorded, readErr
			}
			state.Status, state.StateSeq = domain.RunStatusLost, 3
			state.FailureReason = failure.FailureReason
			return state, nil, err
		}
		return readRun(dir, state.RunID)
	}
	// There is no workload exit to invent. Persist just the terminal state.
	state.Status = domain.RunStatusLost
	state.StateSeq = max(3, state.StateSeq+1)
	if state.FailureReason == "" {
		state.FailureReason = "shim exited without recording exit status"
	}
	state.PID, state.PGID = 0, 0
	return state, nil, writeJSONAtomic(filepath.Join(dir, stateFile), state)
}

const (
	probeLogTailScanBytes = 64 << 10 // Cap per-probe backward log scan to 64 KiB for O(1) probe latency.
	probeLastLogLineBytes = 4 << 10  // Cap reported LastLogLine to 4 KiB.
	probeOutputWaitMax    = 150 * time.Millisecond
)

// Limit derived history independently of live mutexes, scan jobs and
// cancellation. Use disk summaries for histories larger than memory.
const maxCachedRuns = 8192

type runCache[T any] struct {
	mu      sync.Mutex
	entries map[string]T
}

func (c *runCache[T]) Load(id string) (T, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	item, ok := c.entries[id]
	return item, ok
}

func (c *runCache[T]) Store(id string, item T) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.entries == nil {
		c.entries = make(map[string]T)
	}
	if _, ok := c.entries[id]; !ok && len(c.entries) >= maxCachedRuns {
		// Avoid FIFO churn when probes repeatedly walk more than the limit.
		// These entries hold only reconstructible data, never live coordination.
		for old := range c.entries {
			delete(c.entries, old)
			break
		}
	}
	c.entries[id] = item
}

func (c *runCache[T]) Delete(id string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	delete(c.entries, id)
}

func (c *runCache[T]) prune(present map[string]bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for id := range c.entries {
		if !present[id] {
			delete(c.entries, id)
		}
	}
}

type cachedLogTail struct {
	info os.FileInfo
	line string
}

type outputSummary struct {
	dir, file os.FileInfo
	outputs   cachedRunOutputs
}

type terminalVersion struct {
	dir, state, exit os.FileInfo
}

func controlVersion(root *os.Root, dir os.FileInfo) terminalVersion {
	exit, err := root.Lstat(exitFile)
	if err != nil || !exit.Mode().IsRegular() {
		return terminalVersion{}
	}
	state, err := root.Lstat(stateFile)
	if err != nil || !state.Mode().IsRegular() {
		return terminalVersion{}
	}
	return terminalVersion{dir, state, exit}
}

func sameFileVersion(a, b os.FileInfo) bool {
	return os.SameFile(a, b) && a.Size() == b.Size() && a.Mode() == b.Mode() && a.ModTime().Equal(b.ModTime())
}

func (v terminalVersion) matches(other terminalVersion) bool {
	return v.dir != nil && other.dir != nil && os.SameFile(v.dir, other.dir) && sameFileVersion(v.state, other.state) && sameFileVersion(v.exit, other.exit)
}

type terminalSummary struct {
	version terminalVersion
	state   RunStateFile
	exit    RunExitFile
}

// Cache only settled control records. Always rejoin the output cache and
// probe the live log, including idle time, even on a hit.
func (w *Worker) probeRecords(root *os.Root, id string, dir os.FileInfo) (RunStateFile, *RunExitFile, terminalVersion, error) {
	version := controlVersion(root, dir)
	if cached, ok := w.terminals.Load(id); ok {
		if version.matches(cached.version) {
			return cached.state, &cached.exit, terminalVersion{}, nil
		}
		w.terminals.Delete(id)
	}
	state, exit, err := readRunRecords(root, id)
	if err == nil && !state.Status.IsTerminal() {
		state, exit, err = resolveLiveRun(root, state, exit)
		version = terminalVersion{}
	}
	return state, exit, version, err
}

// probeLog fills the log fields of the report. It reads the log only when its size or modification
// time or file identity changed since the last read.
func (w *Worker) probeLog(ctx context.Context, root *os.Root, id string, now time.Time, report *transport.WorkerRunReport) error {
	info, err := root.Stat(logFile)
	if err != nil || !info.Mode().IsRegular() {
		return nil
	}
	tail, ok := w.logTails.Load(id)
	if !ok || !sameFileVersion(tail.info, info) {
		var log *os.File
		log, info, err = openFileIn(root, logFile)
		if err != nil {
			return nil
		}
		defer log.Close()
		tail = cachedLogTail{info: info}
		lines, _, err := tailLogBounded(ctx, log, info.Size(), 1, probeLogTailScanBytes, func(line []byte) bool {
			return len(bytes.TrimSpace(line)) != 0
		})
		if err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
		} else {
			if len(lines) > 0 {
				line := lines[0]
				tail.line = strings.Clone(line[max(0, len(line)-probeLastLogLineBytes):])
			}
			w.logTails.Store(id, tail)
		}
	}
	report.LogBytes = info.Size()
	report.LogIdleSeconds = max(0, now.Sub(info.ModTime()).Seconds())
	report.LastLogLine = tail.line
	return nil
}

func (w *Worker) scanRunOutputsAsync(ctx context.Context, runID string, root *os.Root, dir os.FileInfo, waitDeadline time.Time) (cachedRunOutputs, bool) {
	if cached, ok := w.outputCache.Load(runID); ok {
		file, _ := root.Lstat(outputsFile)
		if os.SameFile(dir, cached.dir) && ((file == nil && cached.file == nil) || (file != nil && cached.file != nil && sameFileVersion(file, cached.file))) {
			return cached.outputs, true
		}
		w.outputCache.Delete(runID)
	}
	// Beyond the memory limit, recover an already completed summary from
	// disk. Do not enqueue it every probe after the shared wait budget expires.
	w.outputCache.mu.Lock()
	full := len(w.outputCache.entries) >= maxCachedRuns
	w.outputCache.mu.Unlock()
	if full {
		var out cachedRunOutputs
		if readJSONIn(root, outputsFile, &out) == nil && out.validFor(runID) {
			return out, true
		}
	}
	job := w.startOutputScan(runID, root.Name())
	if job == nil {
		cached, ok := w.outputCache.Load(runID)
		if !ok || !os.SameFile(dir, cached.dir) {
			return cachedRunOutputs{}, false
		}
		return cached.outputs, true
	}
	if job.pruning {
		return job.result, job.ok
	}

	waitBudget := time.Until(waitDeadline)
	if waitBudget <= 0 {
		select {
		case <-job.done:
			return job.result, job.ok && os.SameFile(dir, job.identity)
		default:
			return cachedRunOutputs{}, false
		}
	}
	timer := time.NewTimer(waitBudget)
	defer timer.Stop()
	select {
	case <-job.done:
		return job.result, job.ok && os.SameFile(dir, job.identity)
	case <-timer.C:
		return cachedRunOutputs{}, false
	case <-ctx.Done():
		return cachedRunOutputs{}, false
	}
}

// Reapers and probes share the same FIFO and one completion channel per run.
func (w *Worker) startOutputScan(runID, dir string) *outputScanJob {
	w.scansMu.Lock()
	defer w.scansMu.Unlock()
	if w.lifeCtx.Err() != nil {
		return nil
	}
	if job := w.scans[runID]; job != nil {
		return job
	}
	if _, ok := w.outputCache.Load(runID); ok {
		return nil
	}
	job := &outputScanJob{dir: dir, done: make(chan struct{})}
	w.scans[runID] = job
	w.scanQueue = append(w.scanQueue, runID)
	w.scanReady.Signal()
	return job
}

func (w *Worker) consumeOutputScans() {
	for {
		w.scansMu.Lock()
		for len(w.scanQueue) == 0 && w.lifeCtx.Err() == nil {
			w.scanReady.Wait()
		}
		if w.lifeCtx.Err() != nil {
			w.scansMu.Unlock()
			return
		}
		id := w.scanQueue[0]
		w.scanQueue[0] = ""
		w.scanQueue = w.scanQueue[1:]
		job, scan := w.scans[id], w.scanOutputs
		w.scansMu.Unlock()

		dir, statErr := os.Stat(job.dir)
		var result cachedRunOutputs
		path := filepath.Join(job.dir, outputsFile)
		ok := readJSON(path, &result) == nil && result.validFor(id)
		if !ok {
			result, ok = scan(w.lifeCtx, job.dir)
			if current, err := os.Stat(job.dir); statErr != nil || err != nil || !os.SameFile(dir, current) {
				ok = false
			}
			if ok && w.lifeCtx.Err() == nil {
				result.RunID, result.Version = id, 1
				// A derived cache write must never suppress a terminal report.
				_ = writeJSONAtomic(path, result)
			}
		}
		file, _ := os.Lstat(path)
		w.scansMu.Lock()
		if ok && statErr == nil && w.lifeCtx.Err() == nil {
			w.outputCache.Store(id, outputSummary{dir, file, result})
			job.identity = dir
			job.result, job.ok = result, true
		}
		delete(w.scans, id)
		close(job.done)
		w.scansMu.Unlock()
	}
}

const outputsFile = "outputs.json"

func (out cachedRunOutputs) validFor(id string) bool {
	if out.Version != 1 || out.RunID != id {
		return false
	}
	for _, path := range out.ResultFiles {
		if validateOutputRelPath(path) != nil {
			return false
		}
	}
	for _, artifact := range out.Artifacts {
		if validateOutputRelPath(artifact.RelPath) != nil || artifact.Name == "" || artifact.SizeBytes < 0 || !assetHash.MatchString(artifact.SHA256) {
			return false
		}
	}
	return true
}

// ScanRunOutputs joins per-entry failures. Even one transient failure
// requires retry. Unsafe paths remain omitted without exposing them.
func scanComplete(err error) bool {
	if joined, ok := err.(interface{ Unwrap() []error }); ok {
		for _, entry := range joined.Unwrap() {
			if !permanentScanError(entry) {
				return false
			}
		}
		return true
	}
	return err == nil || permanentScanError(err)
}

func permanentScanError(err error) bool {
	return errors.Is(err, domain.ErrInvalidArgument) || errors.Is(err, os.ErrPermission)
}

func scanFailure(err error) (cachedRunOutputs, bool) {
	if !permanentScanError(err) {
		return cachedRunOutputs{}, false
	}
	return cachedRunOutputs{Warning: "incomplete outputs: " + err.Error()}, true
}

func scanRunOutputsSync(ctx context.Context, dir string) (cachedRunOutputs, bool) {
	if ctx.Err() != nil {
		return cachedRunOutputs{}, false
	}
	// Require out/ to be a real directory (not a symlink) inside the run directory.
	root, err := os.OpenRoot(dir)
	if err != nil {
		return scanFailure(err)
	}
	defer root.Close()
	outInfo, lstatErr := root.Lstat("out")
	if lstatErr != nil {
		// The workload may remove out/ before exiting. Only absence
		// establishes that there is nothing to collect.
		if errors.Is(lstatErr, os.ErrNotExist) {
			return cachedRunOutputs{}, true
		}
		return scanFailure(lstatErr)
	}
	if !outInfo.IsDir() {
		return cachedRunOutputs{}, true
	}
	var disk RunDiskSpec
	if err := readJSONIn(root, specFile, &disk); err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return cachedRunOutputs{Warning: "incomplete outputs: missing spec.json"}, true
		}
		return scanFailure(err)
	}
	if disk.Spec.RunID != filepath.Base(dir) {
		return cachedRunOutputs{Warning: "incomplete outputs: invalid run ID in spec.json"}, true
	}
	resultPaths := disk.Spec.ResultFiles
	if len(resultPaths) == 0 {
		resultPaths = syncer.DefaultResultFiles
	}
	artifactRefs := make([]syncer.ArtifactRef, len(disk.Spec.Artifacts))
	for i, artifact := range disk.Spec.Artifacts {
		artifactRefs[i] = syncer.ArtifactRef{Name: artifact.Name, Path: artifact.Path}
	}
	// One scan serves results and artifacts, so a bad entry in either cannot hide the valid outputs.
	results, found, err := syncer.ScanRunOutputs(ctx, filepath.Join(dir, "out"), resultPaths, artifactRefs)
	if ctx.Err() != nil || !scanComplete(err) {
		return cachedRunOutputs{}, false
	}
	var out cachedRunOutputs
	if errors.Is(err, os.ErrPermission) {
		out.Warning = "incomplete outputs: permission denied reading a declared output"
	}
	for _, result := range results {
		out.ResultFiles = append(out.ResultFiles, result.RelPath)
	}
	for _, item := range found {
		out.Artifacts = append(out.Artifacts, transport.DiscoveredArtifact{
			Name: item.Name, RelPath: item.RelPath, SHA256: item.SHA256, SizeBytes: item.SizeBytes,
		})
	}
	return out, true
}

func (w *Worker) probeRun(ctx context.Context, id string, now, scanWaitDeadline time.Time) (transport.WorkerRunReport, error) {
	dir := filepath.Join(w.runsDir, id)
	root, err := os.OpenRoot(dir)
	if err != nil {
		return transport.WorkerRunReport{}, err
	}
	defer root.Close()
	identity, err := root.Stat(".")
	if err != nil {
		return transport.WorkerRunReport{}, err
	}
	state, exit, version, err := w.probeRecords(root, id, identity)
	if err != nil {
		return transport.WorkerRunReport{}, err
	}
	if state.Status == domain.RunStatusPreparing {
		// Dispatch holds this mutex across publication and launch. Never wait
		// for its startup timeout on the Probe path.
		runLock := w.retainRunMutex(id)
		defer w.releaseRunMutex(id)
		if runLock.TryLock() {
			state, exit, err = hostProcesses.detectShimLost(dir, state, exit)
			runLock.Unlock()
		}
	} else {
		state, exit, err = hostProcesses.detectShimLost(dir, state, exit)
	}
	// Only a proven loss with a failed persistence step is safe to report
	// from memory. A later probe retries recovery against the disk records.
	if err != nil && state.Status != domain.RunStatusLost {
		return transport.WorkerRunReport{}, err
	}
	report := transport.WorkerRunReport{
		RunID: state.RunID, Status: state.Status, StateSeq: state.StateSeq,
		PID: state.PID, PGID: state.PGID, FailureReason: state.FailureReason,
	}
	if state.StartTime != nil {
		start := *state.StartTime
		report.StartTime = &start
	}
	if state.Status == domain.RunStatusLost {
		endedAt := now
		if err != nil {
			report.FailureReason += ": recovery could not persist state: " + err.Error()
		} else {
			info, err := root.Stat(stateFile)
			if err != nil {
				return report, err
			}
			endedAt = info.ModTime().UTC()
		}
		report.EndedAt = &endedAt
		report.PID, report.PGID = 0, 0
	} else if !state.Status.IsTerminal() {
		if member, _ := inWorkloadGroup(state, state.PID); !member {
			report.PID = 0
			if live, _ := hostProcesses.liveWorkloadGroup(dir, state); !live {
				report.PGID = 0
			}
		}
	}
	if err := w.probeLog(ctx, root, id, now, &report); err != nil {
		return report, err
	}

	if exit == nil {
		return report, nil
	}
	outputs, ready := w.scanRunOutputsAsync(ctx, state.RunID, root, identity, scanWaitDeadline)
	if !ready {
		// Hashing large outputs continues in the background on Worker.lifeCtx so /v1/probe never times out.
		report.Status = domain.RunStatusRunning
		if report.StateSeq >= 3 {
			report.StateSeq = 2
		}
		return report, nil
	}
	if version.dir != nil && state.RunID == id && version.matches(controlVersion(root, identity)) {
		w.terminals.Store(id, terminalSummary{version, state, *exit})
	}
	report.ExitCode, report.EndedAt = &exit.ExitCode, &exit.EndedAt
	report.TermSignal, report.FailureReason = exit.TermSignal, exit.FailureReason
	report.OutputWarning = outputs.Warning
	report.ResultFiles = slices.Clone(outputs.ResultFiles)
	report.Artifacts = slices.Clone(outputs.Artifacts)
	return report, nil
}
