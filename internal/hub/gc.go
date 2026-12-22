package hub

import (
	"context"
	"errors"
	"fmt"
	"math"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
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
	if req.OlderThanSeconds == 0 && !req.Superseded && !req.Smoke {
		return report, fmt.Errorf("%w: gc requires at least one selector (older-than, superseded, or smoke)", domain.ErrInvalidArgument)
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

	if !req.DryRun {
		deleting, err := h.store.ListDeletingArtifactLocations(ctx)
		if err != nil {
			return report, err
		}
		for _, candidate := range deleting {
			recordGCItem(&report, h.gcLocation(ctx, candidate, false))
		}
	}
	candidates, err := h.store.ListGCLocationCandidates(ctx, query)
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
		if err == nil && dryRun {
			item.Action = domain.GCActionWouldDel
			return item
		}
		if err == nil && !shared {
			err = unlinkArtifact(base, rel)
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

func unlinkArtifact(base, rel string) error {
	root, err := os.OpenRoot(base)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	defer root.Close()
	info, err := root.Lstat(rel)
	if err == nil {
		if info.IsDir() {
			return fmt.Errorf("%w: artifact location %q is a directory", domain.ErrInvalidArgument, rel)
		}
		err = root.Remove(rel)
	}
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	return err
}

func (h *Hub) gcSmokeRuns(ctx context.Context, query store.GCLocationQuery, report *domain.GCReport) error {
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
	var refs []string
	var pending []domain.GCItem
	for i, run := range runs {
		if item := outputs[i]; item.Action != "" {
			recordGCItem(report, item)
		}
		ref := domain.SmokeGitRef(run.ID)
		_, refErr := readGitObject(ctx, h.git.BarePath(), ref)
		var exit *exec.ExitError
		refMissing := errors.As(refErr, &exit) && exit.ExitCode() == 1
		if refMissing && report.DryRun {
			continue
		}
		item := domain.GCItem{Kind: "smoke_ref", RunID: run.ID, GitRef: ref}
		if refErr != nil && !refMissing {
			item.Action, item.Reason = domain.GCActionFailed, refErr.Error()
			recordGCItem(report, item)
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
			recordGCItem(report, item)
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
	worker, err := h.workerFor(ctx, node)
	if err != nil {
		return fail(err)
	}
	deleter, ok := worker.WorkerRPC.(runOutputDeleter)
	if !ok {
		return fail(fmt.Errorf("worker %s does not support run output cleanup", node.Name))
	}
	if dryRun {
		probeCtx, cancel := context.WithTimeout(ctx, h.cfg.ProbeTimeout)
		defer cancel()
		if _, err := worker.Probe(probeCtx); err != nil {
			return fail(fmt.Errorf("probe worker %s: %w", node.Name, err))
		}
		item.Action = domain.GCActionWouldDel
		return item
	}

	locations, err := h.store.ListArtifactLocationsByRun(ctx, run.ID)
	if err != nil {
		return fail(err)
	}
	root := filepath.Join(node.WorkRoot, "runs", run.ID)
	var keepPaths []string
	for _, artifactLocations := range locations {
		for _, loc := range artifactLocations {
			if loc.LocationKind != domain.ArtifactLocationKindWorker || loc.NodeID != node.ID || loc.State == domain.ArtifactLocationStateDeleted {
				continue
			}
			// Preserve locations that the artifact pass left in the ledger, including protected and remote copies.
			rel, err := artifactRelativePath(root, loc.AbsPath)
			if err != nil {
				return fail(fmt.Errorf("resolve kept artifact %q under %q: %w", loc.AbsPath, root, err))
			}
			keepPaths = append(keepPaths, filepath.ToSlash(rel))
		}
	}
	slices.Sort(keepPaths)
	cleanupCtx, cancel := context.WithTimeout(ctx, h.cfg.CollectTimeout)
	defer cancel()
	res, err := deleter.DeleteRunOutputs(cleanupCtx, run.ID, transport.DeleteRunOutputsRequest{KeepPaths: slices.Compact(keepPaths)})
	if err != nil {
		return fail(err)
	}
	if res.DeletedFiles > 0 || res.ReclaimedBytes > 0 {
		item.Action, item.SizeBytes = domain.GCActionDeleted, res.ReclaimedBytes
	}
	return item
}
