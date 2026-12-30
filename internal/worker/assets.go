package worker

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"slices"

	"github.com/ennes323/perilea/internal/domain"
	"github.com/ennes323/perilea/internal/syncer"
	"github.com/ennes323/perilea/internal/transport"
)

var assetHash = regexp.MustCompile(`^[0-9a-f]{64}$`)

const maxAssetErrorBytes = 8 << 10

func (w *Worker) PrepareEnv(ctx context.Context, envHash string, req transport.PrepareEnvRequest) (transport.EnvStatus, error) {
	status := transport.EnvStatus{EnvHash: envHash}
	if !assetHash.MatchString(envHash) || req.Files.Hash() != envHash {
		return status, fmt.Errorf("%w: invalid or mismatched environment hash %q", domain.ErrInvalidArgument, envHash)
	}
	if err := ctx.Err(); err != nil {
		return status, err
	}
	if path, preflight, ready := w.envs.Ready(envHash); ready {
		status.State, status.Path, status.Preflight = transport.AssetStateReady, path, preflight
		return status, nil
	}
	w.jobsMu.Lock()
	defer w.jobsMu.Unlock()
	if w.lifeCtx.Err() != nil {
		return status, os.ErrClosed
	}
	status.State = transport.AssetStateBuilding
	if w.envJobs[envHash].State == transport.AssetStateBuilding {
		return status, nil
	}
	// A build that finished after the Ready check above makes this Build return at once.
	started := w.goTracked(func() {
		_, _, err := w.envs.Build(w.lifeCtx, envHash, req.Files)
		w.jobsMu.Lock()
		defer w.jobsMu.Unlock()
		if err == nil {
			delete(w.envJobs, envHash)
			return
		}
		kind := "io"
		var buildErr *syncer.EnvBuildError
		if errors.As(err, &buildErr) {
			kind = buildErr.Kind
		}
		msg := err.Error()
		w.envJobs[envHash] = transport.EnvStatus{
			EnvHash: envHash, State: transport.AssetStateFailed, ErrorKind: kind,
			Error: msg[:min(len(msg), maxAssetErrorBytes)],
		}
	})
	if !started {
		return status, os.ErrClosed
	}
	w.envJobs[envHash] = status
	return status, nil
}

func (w *Worker) EnvStatus(ctx context.Context, envHash string) (transport.EnvStatus, error) {
	status := transport.EnvStatus{EnvHash: envHash}
	if !assetHash.MatchString(envHash) {
		return status, fmt.Errorf("%w: invalid environment hash %q", domain.ErrInvalidArgument, envHash)
	}
	if err := ctx.Err(); err != nil {
		return status, err
	}
	// Read the job before the disk: a build publishes its marker before it drops the job.
	w.jobsMu.Lock()
	job := w.envJobs[envHash]
	w.jobsMu.Unlock()
	if path, preflight, ready := w.envs.Ready(envHash); ready {
		status.State, status.Path, status.Preflight = transport.AssetStateReady, path, preflight
		return status, nil
	}
	switch {
	case job.State == transport.AssetStateBuilding || w.envs.IsLocked(envHash):
		status.State = transport.AssetStateBuilding
	case job.State == transport.AssetStateFailed:
		return job, nil
	default:
		status.State = transport.AssetStateAbsent
	}
	return status, nil
}

func (w *Worker) PrepareDataset(ctx context.Context, name, manifestHash string) (transport.DatasetStatus, error) {
	if err := ctx.Err(); err != nil {
		return transport.DatasetStatus{}, err
	}
	return w.prepareDataset(name, manifestHash, w.datasets.PrepareDeferred)
}

func (w *Worker) prepareDataset(name, manifestHash string, prepare func(string, string) (syncer.DatasetState, func() error, error)) (transport.DatasetStatus, error) {
	// Keep registration and the staging decision ordered even before the
	// background verifier takes the cache lock.
	key := transport.DatasetRef{Name: name, ManifestHash: manifestHash}
	w.datasetUseMu.Lock()
	w.jobsMu.Lock()
	verifying := w.datasetJobs[key].State == transport.AssetStateVerifying
	w.jobsMu.Unlock()
	if verifying {
		w.datasetUseMu.Unlock()
		return transport.DatasetStatus{Name: name, ManifestHash: manifestHash, State: transport.AssetStateVerifying}, nil
	}
	state, cleanup, err := prepare(name, manifestHash)
	if err == nil && state.State == string(transport.AssetStateStaging) {
		w.jobsMu.Lock()
		if w.datasetJobs[key].State == transport.AssetStateFailed {
			delete(w.datasetJobs, key)
		}
		w.jobsMu.Unlock()
	}
	w.datasetUseMu.Unlock()
	// Detached trees belong only to this attempt, even after a partial reset.
	if err = errors.Join(err, cleanup()); err != nil {
		return transport.DatasetStatus{}, err
	}
	return transport.DatasetStatus{
		Name: name, ManifestHash: manifestHash, State: transport.AssetState(state.State),
		Path: state.Path, StagingPath: state.StagingPath, LinkDest: state.LinkDest,
	}, nil
}

func (w *Worker) CommitDataset(ctx context.Context, name, manifestHash string, req transport.CommitDatasetRequest) (transport.DatasetStatus, error) {
	status := transport.DatasetStatus{Name: name, ManifestHash: manifestHash}
	if !domain.ValidAssetName(name) || !assetHash.MatchString(manifestHash) {
		return status, fmt.Errorf("%w: invalid dataset name or manifest hash", domain.ErrInvalidArgument)
	}
	if err := ctx.Err(); err != nil {
		return status, err
	}
	key := transport.DatasetRef{Name: name, ManifestHash: manifestHash}
	// datasetUseMu makes the deletion check, ready check, and job registration one step for DeleteDataset.
	w.datasetUseMu.Lock()
	defer w.datasetUseMu.Unlock()
	if w.deletingDatasets[key] {
		return status, fmt.Errorf("%w: dataset generation is being deleted", domain.ErrConflict)
	}
	path, ready := w.datasets.Ready(name, manifestHash)
	w.jobsMu.Lock()
	defer w.jobsMu.Unlock()
	if ready {
		status.State, status.Path = transport.AssetStateReady, path
		return status, nil
	}
	if w.lifeCtx.Err() != nil {
		return status, os.ErrClosed
	}
	if job, exists := w.datasetJobs[key]; exists {
		// Deliver failure to the next poll once so a subsequent call can verify a retried transfer.
		if job.State == transport.AssetStateFailed {
			delete(w.datasetJobs, key)
		}
		return job, nil
	}
	status.State = transport.AssetStateVerifying
	started := w.goTracked(func() {
		state, err := w.datasets.Commit(w.lifeCtx, name, manifestHash, syncer.DatasetCommitExpect(req))
		w.jobsMu.Lock()
		defer w.jobsMu.Unlock()
		if state.State == string(transport.AssetStateReady) {
			delete(w.datasetJobs, key)
			return
		}
		if err != nil {
			state.ErrorKind, state.Error = "io", err.Error()
		}
		w.datasetJobs[key] = transport.DatasetStatus{
			Name: name, ManifestHash: manifestHash, State: transport.AssetStateFailed,
			ErrorKind: state.ErrorKind, Error: state.Error[:min(len(state.Error), maxAssetErrorBytes)],
		}
	})
	if !started {
		return status, os.ErrClosed
	}
	w.datasetJobs[key] = status
	return status, nil
}

func (w *Worker) DeleteDataset(ctx context.Context, name, manifestHash string) error {
	w.datasetDeleteMu.Lock()
	defer w.datasetDeleteMu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	key := transport.DatasetRef{Name: name, ManifestHash: manifestHash}
	if err := w.claimDatasetDeletion(key); err != nil {
		return err
	}
	defer func() {
		w.datasetUseMu.Lock()
		delete(w.deletingDatasets, key)
		w.datasetUseMu.Unlock()
	}()
	if err := w.datasets.Remove(name, manifestHash, w.isDatasetInUse); err != nil {
		return err
	}
	w.jobsMu.Lock()
	delete(w.datasetJobs, key)
	w.jobsMu.Unlock()
	return nil
}

// claimDatasetDeletion stops new dispatches and verifications of the generation. Dispatches that
// still prepare a run refuse the claim; isDatasetInUse then sees every published run.
func (w *Worker) claimDatasetDeletion(key transport.DatasetRef) error {
	w.datasetUseMu.Lock()
	defer w.datasetUseMu.Unlock()
	w.jobsMu.Lock()
	job := w.datasetJobs[key]
	w.jobsMu.Unlock()
	if job.State == transport.AssetStateVerifying {
		return fmt.Errorf("%w: dataset generation is being verified", domain.ErrConflict)
	}
	if w.preparingDatasets[key] > 0 {
		return fmt.Errorf("%w: dataset generation is in use", domain.ErrConflict)
	}
	w.deletingDatasets[key] = true
	return nil
}

func (w *Worker) isDatasetInUse(name, manifestHash string) bool {
	ids, err := w.runIDs()
	if err != nil {
		return true
	}
	ref := transport.DatasetRef{Name: name, ManifestHash: manifestHash}
	for _, id := range ids {
		dir := filepath.Join(w.runsDir, id)
		state, err := readRunState(dir, id)
		if errors.Is(err, domain.ErrNotFound) || (err == nil && state.Status.IsTerminal()) {
			continue
		}
		var disk RunDiskSpec
		if err := readJSON(filepath.Join(dir, specFile), &disk); err != nil || disk.Spec.RunID != id || slices.Contains(disk.Spec.DatasetRefs, ref) {
			return true
		}
	}
	return false
}
