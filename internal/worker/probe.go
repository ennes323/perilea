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
	ids, err := w.runIDs()
	if err != nil {
		return probe, err
	}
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
	for _, gpu := range gpus {
		external := make([]int, 0, len(gpu.ExternalComputePIDs))
		for _, pid := range gpu.ExternalComputePIDs {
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
	previousSeq := state.StateSeq
	state, exit, err = readRun(dir, state.RunID)
	if err != nil || exit != nil || state.Status.IsTerminal() || state.StateSeq != previousSeq {
		return state, exit, err
	}
	if state.Status == domain.RunStatusPreparing {
		failure := RunExitFile{RunID: state.RunID, ExitCode: -1, EndedAt: time.Now().UTC(), FailureReason: "shim did not publish workload state"}
		if err := finishRun(dir, state, failure); err != nil {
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

type cachedLogTail struct {
	size, mtimeNS int64
	line          string
}

// probeLog fills the log fields of the report. It reads the log only when its size or modification
// time changed since the last read.
func (w *Worker) probeLog(ctx context.Context, root *os.Root, id string, now time.Time, report *transport.WorkerRunReport) error {
	info, err := root.Stat(logFile)
	if err != nil || !info.Mode().IsRegular() {
		return nil
	}
	cached, ok := w.logTails.Load(id)
	tail, _ := cached.(cachedLogTail)
	if !ok || tail.size != info.Size() || tail.mtimeNS != info.ModTime().UnixNano() {
		var log *os.File
		log, info, err = openFileIn(root, logFile)
		if err != nil {
			return nil
		}
		defer log.Close()
		tail = cachedLogTail{size: info.Size(), mtimeNS: info.ModTime().UnixNano()}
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

func (w *Worker) scanRunOutputsAsync(ctx context.Context, runID, dir string, waitDeadline time.Time) (cachedRunOutputs, bool) {
	if cached, ok := w.outputCache.Load(runID); ok {
		return cached.(cachedRunOutputs), true
	}
	job := w.startOutputScan(runID, dir)
	if job == nil {
		// A scan finished since the lookup above, or the Worker is shutting down.
		cached, ok := w.outputCache.Load(runID)
		if !ok {
			return cachedRunOutputs{}, false
		}
		return cached.(cachedRunOutputs), true
	}

	waitBudget := time.Until(waitDeadline)
	if waitBudget <= 0 {
		select {
		case <-job.done:
			return job.result, job.ok
		default:
			return cachedRunOutputs{}, false
		}
	}
	timer := time.NewTimer(waitBudget)
	defer timer.Stop()
	select {
	case <-job.done:
		return job.result, job.ok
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

		result, ok := scan(w.lifeCtx, job.dir)
		w.scansMu.Lock()
		if ok && w.lifeCtx.Err() == nil {
			w.outputCache.Store(id, result)
			job.result, job.ok = result, true
		}
		delete(w.scans, id)
		close(job.done)
		w.scansMu.Unlock()
	}
}

// ScanRunOutputs joins per-entry failures. An unsafe path in one entry must
// not mask a retryable read or hash failure in a sibling.
func scanComplete(err error) bool {
	if joined, ok := err.(interface{ Unwrap() []error }); ok {
		for _, entry := range joined.Unwrap() {
			if !errors.Is(entry, domain.ErrInvalidArgument) {
				return false
			}
		}
		return true
	}
	return err == nil || errors.Is(err, domain.ErrInvalidArgument)
}

func scanRunOutputsSync(ctx context.Context, dir string) (cachedRunOutputs, bool) {
	if ctx.Err() != nil {
		return cachedRunOutputs{}, false
	}
	// Require out/ to be a real directory (not a symlink) inside the run directory.
	root, err := os.OpenRoot(dir)
	if err != nil {
		return cachedRunOutputs{}, false
	}
	defer root.Close()
	outInfo, lstatErr := root.Lstat("out")
	if lstatErr != nil {
		// The workload may remove out/ before exiting. Only absence
		// establishes that there is nothing to collect.
		return cachedRunOutputs{}, errors.Is(lstatErr, os.ErrNotExist)
	}
	if !outInfo.IsDir() {
		return cachedRunOutputs{}, true
	}
	var disk RunDiskSpec
	if err := readJSONIn(root, specFile, &disk); err != nil {
		return cachedRunOutputs{}, false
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
	for _, result := range results {
		out.resultFiles = append(out.resultFiles, result.RelPath)
	}
	for _, item := range found {
		out.artifacts = append(out.artifacts, transport.DiscoveredArtifact{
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
	state, exit, err := readRunIn(root, id)
	if err != nil {
		return transport.WorkerRunReport{}, err
	}
	if state.Status == domain.RunStatusPreparing {
		// Dispatch holds this mutex across publication and launch. Never wait
		// for its startup timeout on the Probe path.
		lock, _ := w.runLocks.LoadOrStore(id, &sync.Mutex{})
		if mu := lock.(*sync.Mutex); mu.TryLock() {
			state, exit, err = hostProcesses.detectShimLost(dir, state, exit)
			mu.Unlock()
		}
	} else {
		state, exit, err = hostProcesses.detectShimLost(dir, state, exit)
	}
	if err != nil {
		return transport.WorkerRunReport{}, err
	}
	report := transport.WorkerRunReport{
		RunID: state.RunID, Status: state.Status, StateSeq: state.StateSeq,
		PID: state.PID, PGID: state.PGID, StartTime: state.StartTime, FailureReason: state.FailureReason,
	}
	if state.Status == domain.RunStatusLost {
		info, err := root.Stat(stateFile)
		if err != nil {
			return report, err
		}
		endedAt := info.ModTime().UTC()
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
	outputs, ready := w.scanRunOutputsAsync(ctx, state.RunID, dir, scanWaitDeadline)
	if !ready {
		// Hashing large outputs continues in the background on Worker.lifeCtx so /v1/probe never times out.
		report.Status = domain.RunStatusRunning
		if report.StateSeq >= 3 {
			report.StateSeq = 2
		}
		return report, nil
	}
	report.ExitCode, report.EndedAt = &exit.ExitCode, &exit.EndedAt
	report.TermSignal, report.FailureReason = exit.TermSignal, exit.FailureReason
	report.ResultFiles = slices.Clone(outputs.resultFiles)
	report.Artifacts = slices.Clone(outputs.artifacts)
	return report, nil
}
