package hub

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"

	"golang.org/x/sys/unix"

	"github.com/ennes323/perilea/internal/domain"
	"github.com/ennes323/perilea/internal/store"

	"github.com/ennes323/perilea/internal/transport"
)

func (h *Hub) PinArtifact(ctx context.Context, req transport.PinArtifactRequest) (domain.Artifact, error) {
	if req.ArtifactID != "" && (req.RunID != "" || req.Name != "") {
		return domain.Artifact{}, fmt.Errorf("%w: artifact ID and run/name selectors are mutually exclusive", domain.ErrInvalidArgument)
	}
	if req.ArtifactID == "" {
		if req.RunID == "" || req.Name == "" {
			return domain.Artifact{}, fmt.Errorf("%w: artifact ID or run ID and name are required", domain.ErrInvalidArgument)
		}
		artifact, err := h.store.GetArtifactByRunAndName(ctx, req.RunID, req.Name)
		if err != nil {
			return domain.Artifact{}, err
		}
		req.ArtifactID = artifact.ID
	}
	h.reconcileMu.Lock()
	defer h.reconcileMu.Unlock()
	if req.Pinned {
		locs, err := h.store.ListArtifactLocations(ctx, req.ArtifactID)
		if err != nil {
			return domain.Artifact{}, err
		}
		hasHub := false
		for _, loc := range locs {
			if loc.LocationKind == domain.ArtifactLocationKindHub && loc.State == domain.ArtifactLocationStatePresent {
				hasHub = true
				break
			}
		}
		if !hasHub {
			checked := make(map[string]bool)
			for _, loc := range locs {
				if loc.LocationKind != domain.ArtifactLocationKindWorker || loc.State != domain.ArtifactLocationStatePresent {
					continue
				}
				if checked[loc.NodeID] {
					continue
				}
				checked[loc.NodeID] = true
				cleaning, err := h.isNodeCleaning(ctx, loc.NodeID)
				if err != nil {
					return domain.Artifact{}, err
				}
				if cleaning {
					return domain.Artifact{}, fmt.Errorf("%w: artifact %s is on an ephemeral node currently being cleaned up",
						domain.ErrConflict, req.ArtifactID)
				}
			}
		}
	}
	return h.store.SetArtifactPinned(ctx, req.ArtifactID, req.Pinned)
}

// isNodeCleaning checks whether pinning would rely on a worker undergoing cleanup.
func (h *Hub) isNodeCleaning(ctx context.Context, nodeID string) (bool, error) {
	node, err := h.store.GetNodeByID(ctx, nodeID)
	if errors.Is(err, domain.ErrNotFound) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return h.ephemeralOperation(node.Name) == ephemeralCleaning, nil
}

// PullArtifact gives the Hub its own verified copy of an artifact.
func (h *Hub) PullArtifact(ctx context.Context, req transport.PullArtifactRequest) (domain.Artifact, error) {
	if req.RunID == "" || req.Name == "" {
		return domain.Artifact{}, fmt.Errorf("%w: run ID and name are required", domain.ErrInvalidArgument)
	}
	artifact, err := h.store.GetArtifactByRunAndName(ctx, req.RunID, req.Name)
	if err != nil {
		return domain.Artifact{}, err
	}
	artifact.Locations, err = h.store.ListArtifactLocations(ctx, artifact.ID)
	if err != nil {
		return domain.Artifact{}, err
	}
	root, err := os.OpenRoot(h.cfg.HubHome)
	if err != nil {
		return domain.Artifact{}, err
	}
	defer root.Close()
	path, _, stale := h.presentHubArtifact(ctx, root, artifact)
	if err := ctx.Err(); err != nil {
		return domain.Artifact{}, err
	}
	// Clear them before the transfer, which can fail.
	if err := h.clearStaleHubLocations(ctx, stale, path); err != nil {
		return domain.Artifact{}, err
	}
	if path == "" {
		if err := h.pullFromWorkers(ctx, artifact); err != nil {
			return domain.Artifact{}, err
		}
	}
	// The pin can change during the transfer.
	artifact, err = h.store.GetArtifactByRunAndName(ctx, req.RunID, req.Name)
	if err != nil {
		return domain.Artifact{}, err
	}
	artifact.Locations, err = h.store.ListArtifactLocations(ctx, artifact.ID)
	return artifact, err
}

// pullFromWorkers tries each node with a present copy until one transfer succeeds.
func (h *Hub) pullFromWorkers(ctx context.Context, artifact domain.Artifact) error {
	failure := fmt.Errorf("%w: no present worker location for artifact %q of run %s", domain.ErrNotFound, artifact.Name, artifact.RunID)
	tried := make(map[string]bool)
	for _, loc := range artifact.Locations {
		if loc.LocationKind != domain.ArtifactLocationKindWorker || loc.State != domain.ArtifactLocationStatePresent || tried[loc.NodeID] {
			continue
		}
		tried[loc.NodeID] = true
		node, err := h.artifactNode(ctx, loc.NodeID)
		if err == nil {
			_, _, _, err = h.pullHubArtifact(ctx, ctx, node, artifact)
			if err == nil {
				return nil
			}
		}
		failure = err
	}
	return failure
}

// presentHubArtifact finds a verified Hub copy among the locations of artifact and lists the Hub locations that lack one.
func (h *Hub) presentHubArtifact(ctx context.Context, root *os.Root, artifact domain.Artifact) (string, blobVersion, []domain.ArtifactLocation) {
	var version blobVersion
	var present string
	var stale []domain.ArtifactLocation
	for _, loc := range artifact.Locations {
		if loc.LocationKind != domain.ArtifactLocationKindHub || loc.State != domain.ArtifactLocationStatePresent {
			continue
		}
		rel, err := artifactRelativePath(h.cfg.HubHome, loc.AbsPath)
		if err == nil {
			info, statErr := root.Stat(rel)
			if statErr == nil && info.Mode().IsRegular() {
				if v, ok := validTeardownBlob(ctx, loc.AbsPath, artifact); ok {
					if present == "" {
						present, version = loc.AbsPath, v
					}
					continue
				}
			}
		}
		stale = append(stale, loc)
	}
	return present, version, stale
}

func (h *Hub) clearStaleHubLocations(ctx context.Context, stale []domain.ArtifactLocation, kept string) error {
	for _, loc := range stale {
		if loc.AbsPath == kept {
			continue
		}
		if err := h.store.RetireArtifactLocation(ctx, loc); err != nil {
			return err
		}
	}
	return nil
}

// Size and mtime alone miss an in-place rewrite that restores the timestamp.
type blobVersion struct {
	dev, ino           uint64
	size, mtime, ctime int64
}

func statBlob(path string) (blobVersion, bool) {
	version, err := localBlobVersion(path)
	return version, err == nil
}

func localBlobVersion(path string) (blobVersion, error) {
	var st unix.Stat_t
	if err := unix.Lstat(path, &st); err != nil {
		return blobVersion{}, &os.PathError{Op: "lstat", Path: path, Err: err}
	}
	if st.Mode&unix.S_IFMT != unix.S_IFREG {
		return blobVersion{}, fmt.Errorf("%w: %q is not a regular file", domain.ErrInvalidArgument, path)
	}
	return blobVersion{uint64(st.Dev), uint64(st.Ino), st.Size, st.Mtim.Nano(), st.Ctim.Nano()}, nil
}

func (v blobVersion) matches(path string) bool {
	current, ok := statBlob(path)
	return ok && v == current
}

func validTeardownBlob(ctx context.Context, path string, artifact domain.Artifact) (blobVersion, bool) {
	version, ok := statBlob(path)
	if !ok {
		return blobVersion{}, false
	}
	hash, size, err := hashRegularFile(ctx, path)
	return version, err == nil && hash == artifact.SHA256 && size == artifact.SizeBytes && version.matches(path)
}

// Check the budget between reads without following a replaced blob symlink.
func hashRegularFile(ctx context.Context, path string) (string, int64, error) {
	f, err := os.OpenFile(path, os.O_RDONLY|unix.O_NOFOLLOW|unix.O_NONBLOCK, 0)
	if err != nil {
		return "", 0, err
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil {
		return "", 0, err
	}
	if !info.Mode().IsRegular() {
		return "", 0, fmt.Errorf("%w: %q is not a regular file", domain.ErrInvalidArgument, path)
	}
	digest := sha256.New()
	size, err := io.Copy(digest, contextReader{ctx, f})
	return fmt.Sprintf("%x", digest.Sum(nil)), size, err
}

type contextReader struct {
	ctx context.Context
	r   io.Reader
}

func (r contextReader) Read(p []byte) (int, error) {
	if err := r.ctx.Err(); err != nil {
		return 0, err
	}
	return r.r.Read(p)
}

func verifyArtifactBytes(artifact domain.Artifact, hash string, size int64) error {
	if size != artifact.SizeBytes {
		return fmt.Errorf("artifact %q size mismatch: expected %d, got %d", artifact.Name, artifact.SizeBytes, size)
	}
	if hash != artifact.SHA256 {
		return fmt.Errorf("artifact %q SHA-256 mismatch: expected %s, got %s", artifact.Name, artifact.SHA256, hash)
	}
	return nil
}

// pullHubArtifact stores the copy that node holds in the blob cache and records the Hub location.
// The boolean reports a Worker transfer, excluding cache registration.
func (h *Hub) pullHubArtifact(ctx, finalCtx context.Context, node domain.Node, artifact domain.Artifact) (string, blobVersion, bool, error) {
	path, exists := h.blobs.Path(artifact.SHA256)
	var version blobVersion
	var valid bool
	if exists {
		version, valid = validTeardownBlob(ctx, path, artifact)
	}
	if err := ctx.Err(); err != nil {
		return "", blobVersion{}, false, err
	}
	transferred := !valid
	if transferred {
		var err error
		path, err = h.downloadArtifactBlob(ctx, node, artifact)
		if err != nil {
			return "", blobVersion{}, false, err
		}
		// BlobCache.Put verified the stream digest before atomic publication.
		version, valid = statBlob(path)
		valid = valid && version.size == artifact.SizeBytes
	}
	for valid {
		if err := ctx.Err(); err != nil {
			return "", blobVersion{}, false, err
		}
		h.reconcileMu.Lock()
		if version.matches(path) {
			_, err := h.store.UpsertArtifactLocation(finalCtx, domain.ArtifactLocation{
				ArtifactID: artifact.ID, LocationKind: domain.ArtifactLocationKindHub, AbsPath: path, State: domain.ArtifactLocationStatePresent,
			})
			h.reconcileMu.Unlock()
			return path, version, transferred, err
		}
		// Rehash outside the lock. Only a valid digest and size allow another
		// iteration, which checks context and then matches the file version
		// under lock before recording the location.
		h.reconcileMu.Unlock()
		version, valid = validTeardownBlob(ctx, path, artifact)
	}
	return "", blobVersion{}, false, fmt.Errorf("artifact %q Hub blob %q changed before location commit", artifact.Name, path)
}

type teardownWriter struct {
	io.Writer
	size int64
}

func (w *teardownWriter) Write(p []byte) (int, error) {
	n, err := w.Writer.Write(p)
	w.size += int64(n)
	return n, err
}

// The physical run directory can differ from the artifact producer.
func workerArtifactPath(node domain.Node, path string) (string, string, error) {
	root := filepath.Join(node.WorkRoot, "runs")
	relative, err := artifactRelativePath(root, path)
	if err != nil {
		return "", "", err
	}
	id, rel, ok := strings.Cut(filepath.ToSlash(relative), "/")
	if !ok || id == "" || id == "." || id == ".." || strings.ContainsAny(id, `/\`) || strings.Contains("/"+path+"/", "/../") {
		return "", "", fmt.Errorf("%w: invalid worker artifact path %q", domain.ErrInvalidArgument, path)
	}
	return id, rel, nil
}

func (h *Hub) downloadArtifactBlob(ctx context.Context, node domain.Node, artifact domain.Artifact) (string, error) {
	failure := fmt.Errorf("%w: no present worker location for artifact %q", domain.ErrNotFound, artifact.Name)
	for _, loc := range artifact.Locations {
		if loc.LocationKind != domain.ArtifactLocationKindWorker || loc.NodeID != node.ID || loc.State != domain.ArtifactLocationStatePresent {
			continue
		}
		id, rel, err := workerArtifactPath(node, loc.AbsPath)
		if err != nil {
			return "", err
		}
		path, err := h.downloadArtifactLocation(ctx, node, artifact, id, rel)
		if err == nil || ctx.Err() != nil {
			return path, err
		}
		failure = err
	}
	return "", failure
}

func (h *Hub) downloadArtifactLocation(ctx context.Context, node domain.Node, artifact domain.Artifact, id, rel string) (string, error) {
	var path string
	var used *workerConnection
	download := func() error {
		return h.bulkTransfer(ctx, node, true, func(ctx context.Context, worker *workerConnection, progress func()) error {
			used = worker
			return streamPipe(ctx, func(ctx context.Context, dst io.Writer) error {
				out := &teardownWriter{Writer: transferWriter{dst, progress}}
				if err := worker.FetchRunFile(ctx, id, rel, out); err != nil {
					return err
				}
				if out.size != artifact.SizeBytes {
					return fmt.Errorf("artifact %q size mismatch: expected %d, got %d", artifact.Name, artifact.SizeBytes, out.size)
				}
				return nil
			}, func(src io.Reader) error {
				var err error
				path, err = h.blobs.Put(ctx, artifact.SHA256, src)
				return err
			})
		})
	}
	err := download()
	if errors.Is(err, context.Canceled) && ctx.Err() == nil {
		next, connectErr := h.workerFor(ctx, node)
		if connectErr != nil {
			return "", errors.Join(err, connectErr)
		}
		if used != next {
			err = download()
		}
	}
	return path, err
}

func (h *Hub) ListArtifacts(ctx context.Context, runID string) ([]domain.Artifact, error) {
	if _, err := h.store.GetRunByID(ctx, runID); err != nil {
		return nil, err
	}
	artifacts, err := h.store.ListArtifactsByRun(ctx, runID)
	if err != nil {
		return nil, err
	}
	locations, err := h.store.ListArtifactLocationsByRun(ctx, runID)
	if err != nil {
		return nil, err
	}
	for i := range artifacts {
		artifacts[i].Locations = locations[artifacts[i].ID]
	}
	return artifacts, nil
}

func (h *Hub) ListRuns(ctx context.Context, req transport.ListRunsRequest) ([]domain.Run, error) {
	filter := store.RunFilter{
		PlanID: req.PlanID, Scope: req.Scope, StepName: req.StepName, Limit: req.Limit,
		IncludeSuperseded: req.IncludeSuperseded, IncludeScratch: req.IncludeScratch,
	}
	if (req.Scope != "" && !req.Scope.Valid()) || req.Limit < 0 {
		return nil, fmt.Errorf("%w: invalid run scope or limit", domain.ErrInvalidArgument)
	}
	if req.ExperimentName != "" {
		exp, err := h.store.GetExperimentByName(ctx, req.ExperimentName)
		if err != nil {
			return nil, err
		}
		filter.ExperimentID = exp.ID
	}
	if req.VariantName != "" {
		if filter.ExperimentID == "" {
			return nil, fmt.Errorf("%w: experiment name is required to filter by variant", domain.ErrInvalidArgument)
		}
		variant, err := h.store.GetVariantByName(ctx, filter.ExperimentID, req.VariantName)
		if err != nil {
			return nil, err
		}
		filter.VariantID = variant.ID
	}
	return h.store.ListRunsFiltered(ctx, filter)
}

func (h *Hub) FetchArtifact(ctx context.Context, runID, name string, dst io.Writer) error {
	artifact, err := h.store.GetArtifactByRunAndName(ctx, runID, name)
	if err != nil {
		return err
	}
	locs, err := h.store.ListArtifactLocations(ctx, artifact.ID)
	if err != nil {
		return err
	}
	for _, loc := range locs {
		if loc.State != domain.ArtifactLocationStatePresent || loc.LocationKind != domain.ArtifactLocationKindHub {
			continue
		}
		err := streamArtifactFile(ctx, h.cfg.HubHome, loc.AbsPath, dst)
		if !errors.Is(err, os.ErrNotExist) {
			return err
		}
	}
	var failure error
	for _, loc := range locs {
		if loc.State != domain.ArtifactLocationStatePresent || loc.LocationKind != domain.ArtifactLocationKindWorker {
			continue
		}
		node, err := h.artifactNode(ctx, loc.NodeID)
		if errors.Is(err, domain.ErrNotFound) {
			continue
		}
		if err != nil {
			return err
		}
		id, rel, err := workerArtifactPath(node, loc.AbsPath)
		if err != nil {
			return err
		}
		if node.Mode == domain.NodeModeLocal && id == runID {
			err := streamArtifactFile(ctx, node.WorkRoot, loc.AbsPath, dst)
			if !errors.Is(err, os.ErrNotExist) {
				return err
			}
		}
		// Verify each candidate before exposing bytes. A short or corrupt
		// copy must not contaminate the stream from the next location.
		tmp, err := h.fetchWorkerArtifact(ctx, node, artifact, id, rel)
		if err == nil {
			defer tmp.Close()
			_, err = io.Copy(dst, contextReader{ctx, io.NewSectionReader(tmp, 0, artifact.SizeBytes)})
			return err
		}
		if ctx.Err() != nil {
			return err
		}
		if !errors.Is(err, domain.ErrNotFound) {
			failure = err
		}
	}
	if failure != nil {
		return failure
	}
	return fmt.Errorf("%w: no available location for artifact %q of run %s", domain.ErrNotFound, name, runID)
}

func (h *Hub) fetchWorkerArtifact(ctx context.Context, node domain.Node, artifact domain.Artifact, id, rel string) (*os.File, error) {
	tmp, err := os.CreateTemp(h.cfg.HubHome, ".fetch-*")
	if err != nil {
		return nil, err
	}
	defer os.Remove(tmp.Name())

	digest := sha256.New()
	out := &teardownWriter{Writer: io.MultiWriter(tmp, digest)}
	err = h.bulkTransfer(ctx, node, false, func(ctx context.Context, worker *workerConnection, progress func()) error {
		return worker.FetchRunFile(ctx, id, rel, transferWriter{out, progress})
	})
	if err == nil {
		err = verifyArtifactBytes(artifact, fmt.Sprintf("%x", digest.Sum(nil)), out.size)
	}
	if err != nil {
		tmp.Close()
		return nil, err
	}
	return tmp, nil
}

func (h *Hub) CheckoutRun(ctx context.Context, runID string, dst io.Writer) error {
	run, err := h.store.GetRunByID(ctx, runID)
	if err != nil {
		return err
	}
	return h.git.ExportTreeTar(ctx, run.SnapshotCommit, dst)
}

func (h *Hub) artifactNode(ctx context.Context, id string) (domain.Node, error) {
	node, err := h.store.GetNodeByID(ctx, id)
	if !errors.Is(err, domain.ErrNotFound) {
		return node, err
	}
	nodes, err := h.store.ListNodes(ctx, true)
	if err != nil {
		return domain.Node{}, err
	}
	for _, node := range nodes {
		if node.ID == id {
			return node, nil
		}
	}
	return domain.Node{}, fmt.Errorf("%w: node %s", domain.ErrNotFound, id)
}

func artifactRelativePath(root, path string) (string, error) {
	rel, err := filepath.Rel(root, path)
	if err != nil || rel == "." || !filepath.IsLocal(rel) {
		return "", fmt.Errorf("%w: artifact path %q is outside %q", domain.ErrInvalidArgument, path, root)
	}
	return rel, nil
}

func streamArtifactFile(ctx context.Context, base, path string, dst io.Writer) error {
	rel, err := artifactRelativePath(base, path)
	if err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	root, err := os.OpenRoot(base)
	if err != nil {
		return err
	}
	defer root.Close()
	file, err := root.Open(rel)
	if err != nil {
		return err
	}
	defer file.Close()
	info, err := file.Stat()
	if err != nil {
		return err
	}
	if !info.Mode().IsRegular() {
		return fmt.Errorf("%w: artifact %q is not a regular file", domain.ErrInvalidArgument, path)
	}
	_, err = io.Copy(dst, file)
	return err
}
