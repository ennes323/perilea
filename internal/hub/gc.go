package hub

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/ennes323/perilea/internal/domain"
	"github.com/ennes323/perilea/internal/store"
	"github.com/ennes323/perilea/internal/transport"
)

type runOutputDeleter interface {
	DeleteRunOutputs(context.Context, string, transport.DeleteRunOutputsRequest) (transport.DeleteRunOutputsResponse, error)
}

func (h *Hub) RunGC(ctx context.Context, req transport.GCRequest) (domain.GCReport, error) {
	report := domain.GCReport{DryRun: req.DryRun}
	if req.OlderThanSeconds < 0 {
		return report, fmt.Errorf("%w: older-than must be nonnegative", domain.ErrInvalidArgument)
	}
	if req.RunOutputs && req.Smoke {
		return report, fmt.Errorf("%w: run-outputs and smoke select disjoint scopes", domain.ErrInvalidArgument)
	}
	if req.OlderThanSeconds == 0 && !req.Superseded && !req.Smoke && !req.RunOutputs {
		return report, fmt.Errorf("%w: gc requires at least one selector (older-than, superseded, smoke, or run-outputs)", domain.ErrInvalidArgument)
	}
	h.gcMu.Lock()
	defer h.gcMu.Unlock()

	query := store.GCLocationQuery{SupersededOnly: req.Superseded, SmokeOnly: req.Smoke}
	if req.ExperimentName != "" {
		exp, err := h.currentExperiment(ctx, req.ExperimentName)
		if err != nil {
			return report, err
		}
		query.ExperimentID = exp.ID
	}
	if req.OlderThanSeconds > 0 {
		age := time.Duration(min(req.OlderThanSeconds, math.MaxInt64/int64(time.Second))) * time.Second
		cutoff := h.cfg.Clock().Add(-age).UTC()
		query.OlderThan = &cutoff
	}

	// This selector never authorizes retiring a registered location, even
	// an interrupted deletion or one that matches a second selector.
	if req.RunOutputs {
		err := h.gcFormalRuns(ctx, query, &report)
		return report, err
	}
	if !req.DryRun {
		deleting, err := h.store.ListDeletingArtifactLocationSummaries(ctx)
		if err != nil {
			return report, err
		}
		for _, candidate := range deleting {
			recordGCItem(&report, h.gcLocation(ctx, candidate, false))
		}
	}
	candidates, err := h.store.ListGCLocationSummaries(ctx, query)
	if err != nil {
		return report, err
	}
	for _, candidate := range candidates {
		if !req.DryRun && candidate.Location.State == domain.ArtifactLocationStateDeleting {
			continue
		}
		recordGCItem(&report, h.gcLocation(ctx, candidate, req.DryRun))
	}
	if req.Smoke {
		if err := h.gcSmokeRuns(ctx, query, &report); err != nil {
			return report, err
		}
	}
	return report, ctx.Err()
}

func recordGCItem(report *domain.GCReport, item domain.GCItem) {
	report.Items = append(report.Items, item)
	switch item.Action {
	case domain.GCActionWouldDel:
		if report.DryRun {
			report.ReclaimableBytes += item.SizeBytes
		}
	case domain.GCActionDeleted:
		report.DeletedCount++
		report.ReclaimedBytes += item.SizeBytes
	case domain.GCActionProtected:
		report.ProtectedCount++
	case domain.GCActionFailed:
		report.FailedCount++
	}
}

func (h *Hub) gcLocation(ctx context.Context, candidate store.GCLocationCandidate, dryRun bool) domain.GCItem {
	loc, artifact := candidate.Location, candidate.Artifact
	item := domain.GCItem{
		Kind: "artifact_location", RunID: candidate.Run.ID, ArtifactID: artifact.ID,
		LocationID: loc.ID, Name: artifact.Name, Path: loc.AbsPath, SizeBytes: artifact.SizeBytes,
	}
	base, rel, pathErr := h.gcLocationPath(ctx, loc)
	if !dryRun {
		// A pull records its copy under the same lock, so it sees either the file or its removal.
		h.reconcileMu.Lock()
		defer h.reconcileMu.Unlock()
	}
	var weight, protected bool
	var reason string
	var err error
	if loc.LocationKind == domain.ArtifactLocationKindHub {
		weight, err = h.store.ActiveRunReadsBaseWeight(ctx, artifact.SHA256)
	}
	switch {
	case err != nil:
	case weight && loc.State == domain.ArtifactLocationStatePresent:
		protected, reason = true, "active_run_base_weight"
	case !dryRun && pathErr == nil:
		// The location can have changed since the selection.
		loc, protected, reason, err = h.store.BeginArtifactLocationDelete(ctx, loc.ID)
	case loc.State == domain.ArtifactLocationStatePresent:
		protected, reason, err = h.store.InspectArtifactProtection(ctx, artifact.ID)
	}
	switch {
	case err != nil:
		item.Action, item.Reason = domain.GCActionFailed, err.Error()
	case protected:
		item.Action, item.Reason = domain.GCActionProtected, reason
	case pathErr != nil:
		item.Action, item.Reason = domain.GCActionFailed, pathErr.Error()
	case loc.State == domain.ArtifactLocationStateDeleted:
		item.Action, item.SizeBytes, item.Reason = domain.GCActionDeleted, 0, "location already retired"
	default:
		shared, err := h.store.HasOtherActiveLocationsAtPath(ctx, loc.ID, loc.LocationKind, loc.NodeID, loc.AbsPath)
		// An interrupted removal ends in the ledger, and the run keeps the file.
		shared = shared || weight
		if err == nil && shared {
			item.SizeBytes, item.Reason = 0, "shared physical file preserved"
		}
		if err == nil && !shared {
			var present bool
			present, err = gcArtifactFile(base, rel, dryRun)
			if err == nil && !present {
				item.SizeBytes, item.Reason = 0, "file already absent"
			}
		}
		if err == nil && dryRun {
			item.Action = domain.GCActionWouldDel
			return item
		}

		if err == nil {
			_, err = h.store.FinishArtifactLocationDelete(ctx, loc.ID)
		}
		if err != nil {
			item.Action, item.Reason = domain.GCActionFailed, err.Error()
		} else {
			item.Action = domain.GCActionDeleted
		}
	}
	return item
}

func (h *Hub) gcLocationPath(ctx context.Context, loc domain.ArtifactLocation) (base, rel string, err error) {
	base = h.cfg.HubHome
	if loc.LocationKind == domain.ArtifactLocationKindWorker {
		node, err := h.artifactNode(ctx, loc.NodeID)
		if err != nil {
			return "", "", err
		}
		if node.Mode != domain.NodeModeLocal {
			return "", "", fmt.Errorf("cannot remove artifact on remote worker %s", node.Name)
		}
		base = node.WorkRoot
	}
	rel, err = artifactRelativePath(base, loc.AbsPath)
	return base, rel, err
}

func gcArtifactFile(base, rel string, dryRun bool) (bool, error) {
	root, err := os.OpenRoot(base)
	if errors.Is(err, os.ErrNotExist) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	defer root.Close()
	info, err := root.Lstat(rel)
	if err == nil {
		if info.IsDir() {
			return false, fmt.Errorf("%w: artifact location %q is a directory", domain.ErrInvalidArgument, rel)
		}
		if dryRun {
			return true, nil
		}
		err = root.Remove(rel)
	}
	if errors.Is(err, os.ErrNotExist) {
		return false, nil
	}
	return err == nil, err
}

func (h *Hub) gcSmokeRuns(ctx context.Context, query store.GCLocationQuery, report *domain.GCReport) error {
	// This fenced selection must succeed before any Worker cleanup, even
	// for runs without artifacts. ListArtifactsByRun checks the fence again
	// before authorizing ref and metadata removal.
	runs, err := h.store.ListRunsFiltered(ctx, store.RunFilter{
		ExperimentID: query.ExperimentID, Scope: domain.RunScopeScratch,
		OlderThan: query.OlderThan, IncludeSuperseded: true,
		Statuses: []domain.RunStatus{domain.RunStatusSucceeded, domain.RunStatusFailed,
			domain.RunStatusCancelled, domain.RunStatusLost, domain.RunStatusBlocked},
	})
	if err != nil {
		return err
	}
	runs = slices.DeleteFunc(runs, func(run domain.Run) bool {
		return query.SupersededOnly && run.SupersededBy == "" || query.OlderThan != nil && run.EndedAt != nil && !run.EndedAt.Before(*query.OlderThan)
	})
	outputs := make([]domain.GCItem, len(runs))
	if report.DryRun {
		// Reachability belongs to the node, independent of the number of smoke runs.
		probes := make(map[string]domain.GCItem)
		for i, run := range runs {
			item, ok := probes[run.NodeID]
			if !ok {
				item = h.gcSmokeRunOutputs(ctx, run, true)
				probes[run.NodeID] = item
			}
			item.RunID = run.ID
			outputs[i] = item
		}
	} else {
		parallelFor(len(runs), func(i int) { outputs[i] = h.gcSmokeRunOutputs(ctx, runs[i], false) })
	}
	if len(runs) == 0 {
		return nil
	}
	// Use the same run-ID namespace as publication. An enumeration error
	// must never look like absence and authorize metadata removal.
	cmd := readGitCommand(ctx, h.git.BarePath(), "for-each-ref", "--format=%(refname)", domain.SmokeGitRef(""))
	raw, refErr := cmd.Output()
	present := make(map[string]bool)
	for ref := range strings.Lines(string(raw)) {
		present[strings.TrimSuffix(ref, "\n")] = true
	}
	var refs []string
	var pending []domain.GCItem
	for i, run := range runs {
		if item := outputs[i]; item.Action != "" {
			recordGCItem(report, item)
		}
		ref := domain.SmokeGitRef(run.ID)
		refMissing := refErr == nil && !present[ref]
		if refMissing && report.DryRun {
			continue
		}
		item := domain.GCItem{Kind: "smoke_ref", RunID: run.ID, GitRef: ref}
		if refErr != nil {
			item.Action, item.Reason = domain.GCActionFailed, refErr.Error()
			recordGCItem(report, item)
			continue
		}

		// The output result belongs to this run even when it has no ref.
		// A live Worker can still need both the ref and dispatch metadata.
		if outputs[i].Action == domain.GCActionProtected {
			if !refMissing {
				item.Action, item.Reason = domain.GCActionProtected, outputs[i].Reason
				recordGCItem(report, item)
			}
			continue
		}
		artifacts, err := h.store.ListArtifactsByRun(ctx, run.ID)
		if err != nil {
			return err
		}
		for _, artifact := range artifacts {
			protected, reason, err := h.store.InspectArtifactProtection(ctx, artifact.ID)
			if err != nil {
				return err
			}
			if protected {
				item.Action, item.Reason = domain.GCActionProtected, reason
				break
			}
		}
		if item.Action != "" {
			if !refMissing {
				recordGCItem(report, item)
			}
		} else if report.DryRun {
			item.Action = domain.GCActionWouldDel
			recordGCItem(report, item)
		} else if refMissing {
			if err := h.removeRunMetadata(run.ID); err != nil {
				item.Action, item.Reason = domain.GCActionFailed, err.Error()
				recordGCItem(report, item)
			}
		} else {
			refs = append(refs, ref)
			pending = append(pending, item)
		}
	}
	if len(refs) > 0 {
		deleteErr := h.git.DeleteRefs(ctx, refs)
		if deleteErr == nil {
			report.DeletedRefs = append(report.DeletedRefs, refs...)
		}
		for _, item := range pending {
			err := deleteErr
			if err == nil {
				err = h.removeRunMetadata(item.RunID)
			}
			if err != nil {
				item.Action, item.Reason = domain.GCActionFailed, err.Error()
			} else {
				item.Action = domain.GCActionDeleted
			}
			recordGCItem(report, item)
		}
	}
	return nil
}

func (h *Hub) gcSmokeRunOutputs(ctx context.Context, run domain.Run, dryRun bool) (item domain.GCItem) {
	if run.NodeID == "" {
		return item
	}
	item = domain.GCItem{Kind: "smoke_run_outputs", RunID: run.ID}
	fail := func(err error) domain.GCItem {
		item.Action, item.Reason = domain.GCActionFailed, err.Error()
		return item
	}
	node, err := h.artifactNode(ctx, run.NodeID)
	if errors.Is(err, domain.ErrNotFound) || node.RetiredAt != nil {
		return item
	}
	if err != nil {
		return fail(err)
	}
	// Even Health can fall back to a state-changing probe on a legacy Worker.
	if dryRun {
		if node.Status == domain.NodeStatusOffline {
			return fail(fmt.Errorf("worker is unreachable: node %s is offline", node.Name))
		}
		item.Action = domain.GCActionWouldDel
		return item
	}
	worker, err := h.workerFor(ctx, node)
	if err != nil {
		return fail(err)
	}
	deleter, ok := worker.WorkerRPC.(runOutputDeleter)
	if !ok {
		return fail(fmt.Errorf("worker %s does not support run output cleanup", node.Name))
	}
	keepPaths, err := h.runOutputKeepPaths(ctx, node, run.ID)
	if err != nil {
		return fail(err)
	}
	cleanupCtx, cancel := context.WithTimeout(ctx, h.cfg.CollectTimeout)
	defer cancel()
	res, err := deleter.DeleteRunOutputs(cleanupCtx, run.ID, transport.DeleteRunOutputsRequest{KeepPaths: keepPaths})
	if errors.Is(err, domain.ErrConflict) {
		item.Action, item.Reason = domain.GCActionProtected, err.Error()
		return item
	}
	if err != nil {
		return fail(err)
	}
	if res.DeletedFiles > 0 || res.ReclaimedBytes > 0 {
		item.Action, item.SizeBytes = domain.GCActionDeleted, res.ReclaimedBytes
	}
	return item
}

func eligibleFormalRun(run domain.Run, q store.GCLocationQuery) bool {
	return run.NodeID != "" && (run.Scope == domain.RunScopePlan || run.Scope == domain.RunScopeMatrix) &&
		(run.Status == domain.RunStatusFailed || run.Status == domain.RunStatusCancelled) &&
		(!q.SupersededOnly || run.SupersededBy != "") &&
		(q.ExperimentID == "" || run.ExperimentID == q.ExperimentID) &&
		(q.OlderThan == nil || run.CreatedAt.Before(*q.OlderThan) && (run.EndedAt == nil || run.EndedAt.Before(*q.OlderThan)))
}

func (h *Hub) gcFormalRuns(ctx context.Context, q store.GCLocationQuery, report *domain.GCReport) error {
	runs, err := h.store.ListRunsFiltered(ctx, store.RunFilter{
		ExperimentID: q.ExperimentID, OlderThan: q.OlderThan, IncludeSuperseded: true,
		Statuses: []domain.RunStatus{domain.RunStatusFailed, domain.RunStatusCancelled},
	})
	if err != nil {
		return err
	}
	for _, run := range runs {
		if err := ctx.Err(); err != nil {
			return err
		}
		if !eligibleFormalRun(run, q) {
			continue
		}
		item := domain.GCItem{Kind: "run_outputs", RunID: run.ID, NodeID: run.NodeID}
		items, err := h.gcFormalOutputs(ctx, run, q, item, report.DryRun)
		if err != nil {
			item.Action, item.Reason = domain.GCActionFailed, err.Error()
			if errors.Is(err, domain.ErrConflict) {
				item.Action = domain.GCActionProtected
			}
			recordGCItem(report, item)
			continue
		}
		for _, result := range items {
			recordGCItem(report, result)
		}
	}
	return ctx.Err()
}

// Keep every live location under this run, including copies registered to
// another producer and locations in the middle of a deletion. Worker cleanup
// also preserves their ancestors and the targets of retained symlinks.
func (h *Hub) runOutputKeepPaths(ctx context.Context, node domain.Node, id string) ([]string, error) {
	locations, err := h.store.ListActiveWorkerLocationsByNode(ctx, node.ID)
	if err != nil {
		return nil, err
	}
	root := filepath.Join(node.WorkRoot, "runs", id)
	var keep []string
	for _, loc := range locations {
		rel, err := artifactRelativePath(root, loc.AbsPath)
		if err != nil {
			if loc.RunID == id {
				return nil, err
			}
			continue
		}
		keep = append(keep, filepath.ToSlash(rel))
	}
	slices.Sort(keep)
	return slices.Compact(keep), nil
}

func (h *Hub) gcFormalOutputs(ctx context.Context, run domain.Run, q store.GCLocationQuery, item domain.GCItem, dry bool) ([]domain.GCItem, error) {
	node, err := h.artifactNode(ctx, run.NodeID)
	if errors.Is(err, domain.ErrNotFound) || node.RetiredAt != nil {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(ctx, h.cfg.CollectTimeout)
	defer cancel()
	var deleter runOutputDeleter
	if !dry {
		worker, err := h.workerFor(ctx, node)
		if err != nil {
			return nil, err
		}
		var ok bool
		deleter, ok = worker.WorkerRPC.(runOutputDeleter)
		if !ok {
			return nil, fmt.Errorf("%w: worker %s does not support run output cleanup", domain.ErrPrecondition, node.Name)
		}
		if node.Mode.IsRemote() {
			// Read only the status of this run, without a full inventory probe.
			reply, err := worker.LogsTail(ctx, run.ID, transport.LogsTailRequest{TailLines: 1})
			if errors.Is(err, domain.ErrNotFound) {
				return nil, nil
			}
			if err != nil {
				return nil, err
			}
			if reply.RunID != run.ID || reply.RunStatus != run.Status {
				return nil, fmt.Errorf("%w: Worker has not confirmed %s", domain.ErrConflict, run.Status)
			}
		}
	}
	if node.Mode == domain.NodeModeLocal {
		root, err := openRunRoot(node.WorkRoot, run.ID)
		if errors.Is(err, os.ErrNotExist) {
			return nil, nil
		}
		if err != nil {
			return nil, err
		}
		defer root.Close()
		f, _, err := openPinnedFile(root, "state.json")
		if err != nil {
			return nil, err
		}
		var state struct {
			ID     string           `json:"run_id"`
			Status domain.RunStatus `json:"status"`
		}
		err = json.NewDecoder(io.LimitReader(f, 1<<20)).Decode(&state)
		f.Close()
		if err != nil {
			return nil, err
		}
		if state.ID != run.ID || state.Status != run.Status {
			return nil, fmt.Errorf("%w: Worker has not confirmed %s", domain.ErrConflict, run.Status)
		}
		if dry {
			keep, err := h.runOutputKeepPaths(ctx, node, run.ID)
			if err != nil {
				return nil, err
			}
			return previewFormalOutputs(ctx, root, keep, item)
		}
	} else if dry {
		// Passive dry-run does not connect to remote Workers, and ListRunOutputs
		// is bounded and excludes work/ and symlinks. Report preview unavailable
		// without failing the dry-run exit status.
		item.Action = domain.GCActionProtected
		item.Reason = fmt.Sprintf("preview unavailable: Worker %s cannot preview remote out/ and work/ entries during passive dry-run", node.Name)
		return []domain.GCItem{item}, nil
	}
	// Refresh after any connection setup and Worker I/O. Never hold the
	// reconciliation lock across the potentially slow cleanup RPC.
	current, err := h.store.GetRunByID(ctx, run.ID)
	if err != nil {
		return nil, err
	}
	latest, err := h.store.GetNodeByID(ctx, node.ID)
	if err != nil {
		return nil, err
	}
	if !eligibleFormalRun(current, q) || current.Status != run.Status || current.NodeID != node.ID || !sameWorkerEndpoint(latest, node) || latest.InstanceID != node.InstanceID {
		return nil, fmt.Errorf("%w: run or Worker changed during cleanup", domain.ErrConflict)
	}
	keep, err := h.runOutputKeepPaths(ctx, node, run.ID)
	if err != nil {
		return nil, err
	}
	result, err := deleter.DeleteRunOutputs(ctx, run.ID, transport.DeleteRunOutputsRequest{KeepPaths: keep})
	if err != nil {
		return nil, err
	}
	if result.DeletedFiles == 0 && result.ReclaimedBytes == 0 {
		return nil, nil
	}
	item.Action, item.DeletedFiles, item.SizeBytes = domain.GCActionDeleted, result.DeletedFiles, result.ReclaimedBytes
	return []domain.GCItem{item}, nil
}

func previewFormalOutputs(ctx context.Context, root *os.Root, keep []string, item domain.GCItem) ([]domain.GCItem, error) {
	var items []domain.GCItem
	item.Action = domain.GCActionWouldDel
	for _, base := range []string{"out", "work"} {
		dir, err := openPinnedDirectory(root, base)
		if errors.Is(err, os.ErrNotExist) {
			continue
		}
		if err != nil {
			return nil, err
		}
		err = fs.WalkDir(dir.FS(), ".", func(path string, d fs.DirEntry, err error) error {
			if err != nil {
				return err
			}
			if err := ctx.Err(); err != nil {
				return err
			}
			if path == "." {
				return nil
			}
			rel := base + "/" + path
			_, kept := slices.BinarySearch(keep, rel)
			i, _ := slices.BinarySearch(keep, rel+"/")
			if d.Type()&os.ModeSymlink != 0 && (kept || i < len(keep) && strings.HasPrefix(keep[i], rel+"/")) {
				return fmt.Errorf("%w: cannot preview retained symlink %q", domain.ErrPrecondition, rel)
			}
			if kept {
				if d.IsDir() {
					return fs.SkipDir
				}
				return nil
			}
			if d.IsDir() {
				return nil
			}
			info, err := d.Info()
			if err != nil {
				return err
			}
			item.Path, item.SizeBytes = rel, 0
			if info.Mode().IsRegular() {
				item.SizeBytes = info.Size()
			}
			items = append(items, item)
			return nil
		})
		dir.Close()
		if err != nil {
			return nil, err
		}
	}
	return items, nil
}
