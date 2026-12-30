package hub

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"

	"github.com/ennes323/perilea/internal/domain"
	"github.com/ennes323/perilea/internal/transport"
)

type diffTarget struct {
	ref      string
	commit   string
	treeHash string
	revision *int
	run      *domain.Run
	variant  *domain.Variant
	deps     []domain.RunDep
}

func (s *researchService) Diff(ctx context.Context, req transport.DiffRequest) (domain.DiffReport, error) {
	if req.RefA == "" {
		return domain.DiffReport{}, fmt.Errorf("%w: a diff reference is required", domain.ErrInvalidArgument)
	}
	experiment := req.ExperimentName
	if experiment == "" {
		for _, ref := range []string{req.RefA, req.RefB} {
			if name, _, qualified := strings.Cut(ref, "/"); qualified {
				experiment = name
				break
			}
		}
	}
	from, err := s.resolveDiffTarget(ctx, experiment, req.RefA)
	if err != nil {
		return domain.DiffReport{}, err
	}

	var to diffTarget
	if req.RefB != "" {
		if experiment == "" && from.run != nil {
			exp, err := s.store.GetExperimentByID(ctx, from.run.ExperimentID)
			if err != nil {
				return domain.DiffReport{}, err
			}
			experiment = exp.Name
		}
		to, err = s.resolveDiffTarget(ctx, experiment, req.RefB)
		if err != nil {
			return domain.DiffReport{}, err
		}
	} else {
		to = from
		var baseID string
		switch {
		case to.run != nil && to.run.Scope == domain.RunScopeScratch:
			baseID = to.run.BaseVariantID
		case to.variant != nil:
			baseID = to.variant.ParentVariantID
		}
		if baseID == "" {
			return domain.DiffReport{}, fmt.Errorf("%w: %q has no default comparison base", domain.ErrInvalidArgument, req.RefA)
		}
		base, err := s.store.GetVariantByID(ctx, baseID)
		if err != nil {
			return domain.DiffReport{}, err
		}
		exp, err := s.store.GetExperimentByID(ctx, base.ExperimentID)
		if err != nil {
			return domain.DiffReport{}, err
		}
		from = diffTarget{
			ref: exp.DisplayName() + "/" + base.DisplayName(), commit: base.SnapshotCommit,
			treeHash: base.CodeTreeHash, revision: &base.Revision, variant: &base,
		}
	}
	var code domain.DiffResult
	isScratch := (from.run != nil && from.run.Scope == domain.RunScopeScratch) ||
		(to.run != nil && to.run.Scope == domain.RunScopeScratch)
	sameCommit := from.commit != "" && from.commit == to.commit
	sameNonScratchTree := !isScratch && from.treeHash != "" && from.treeHash == to.treeHash
	if !sameCommit && !sameNonScratchTree {
		code, err = s.git.Diff(ctx, from.commit, to.commit)
		if err != nil {
			return domain.DiffReport{}, err
		}
	}
	if from.run != nil && to.run != nil {
		deps, err := s.store.ListRunDepsByRunIDs(ctx, []string{from.run.ID, to.run.ID})
		if err != nil {
			return domain.DiffReport{}, err
		}
		from.deps, to.deps = deps[from.run.ID], deps[to.run.ID]
	}
	config, err := diffConfig(from, to)
	if err != nil {
		return domain.DiffReport{}, err
	}
	return domain.DiffReport{
		FromRef: from.ref, ToRef: to.ref, FromCommit: from.commit, ToCommit: to.commit,
		Stat: code.Stat, Patch: code.Patch, ConfigDiffs: config,
	}, nil
}

func (s *researchService) resolveDiffTarget(ctx context.Context, experiment, ref string) (diffTarget, error) {
	if !strings.ContainsAny(ref, "/@") {
		run, err := s.store.GetRunByID(ctx, ref)
		if err == nil {
			return diffTarget{
				ref: ref, commit: run.SnapshotCommit, treeHash: run.CodeTreeHash,
				revision: run.VariantRevision, run: &run,
			}, nil
		}
		if !errors.Is(err, domain.ErrNotFound) {
			return diffTarget{}, err
		}
	}
	name := ref
	qualifiedRef, variantName, qualified := strings.Cut(ref, "/")
	if qualified {
		experiment, name = qualifiedRef, variantName
	}
	if experiment == "" {
		return diffTarget{}, fmt.Errorf("%w: experiment is required for variant reference %q", domain.ErrInvalidArgument, ref)
	}
	var revision int
	var err error
	before, after, pinned := strings.Cut(name, "@r")
	if pinned {
		revision, err = strconv.Atoi(after)
		if err != nil || revision <= 0 {
			return diffTarget{}, fmt.Errorf("%w: invalid variant revision %q", domain.ErrInvalidArgument, ref)
		}
		name = before
	}
	exp, err := s.store.GetExperimentByName(ctx, experiment)
	if err != nil {
		return diffTarget{}, err
	}
	variant, err := s.store.GetVariantByName(ctx, exp.ID, name)
	if err != nil {
		return diffTarget{}, err
	}
	// The label keeps the shape of the reference and shows current names.
	label := variant.DisplayName()
	if qualified {
		label = exp.DisplayName() + "/" + label
	}
	if pinned {
		label += "@r" + strconv.Itoa(revision)
	}
	commit, treeHash := variant.SnapshotCommit, variant.CodeTreeHash
	if revision == 0 {
		revision = variant.Revision
	} else if revision != variant.Revision {
		rev, err := s.store.GetVariantRevision(ctx, variant.ID, revision)
		if err != nil {
			return diffTarget{}, err
		}
		commit, treeHash = rev.SnapshotCommit, rev.CodeTreeHash
	}
	return diffTarget{ref: label, commit: commit, treeHash: treeHash, revision: &revision, variant: &variant}, nil
}

// Order-only edges have no content. Keep their producer IDs in lineage,
// including multiple parents without an alias.
func upstreamInputs(deps []domain.RunDep) map[string]string {
	inputs := map[string]string{}
	for _, d := range deps {
		if d.ArtifactSHA256 != "" {
			inputs[d.Alias] = d.ArtifactSHA256
		}
	}
	return inputs
}

func upstreamRuns(deps []domain.RunDep) map[string][]string {
	runs := map[string][]string{}
	for _, d := range deps {
		runs[d.Alias] = append(runs[d.Alias], d.DependsOnRunID)
	}
	return runs
}

func diffConfig(from, to diffTarget) ([]domain.ConfigDiffEntry, error) {
	type field struct {
		name        string
		left, right any
	}
	fields := []field{
		{"code_tree_hash", from.treeHash, to.treeHash},
		{"revision", from.revision, to.revision},
	}
	if a, b := from.run, to.run; a != nil && b != nil {
		fields = []field{
			{"command", a.Command, b.Command},
			{"step_name", a.StepName, b.StepName},
			{"matrix_vars", a.MatrixVars, b.MatrixVars},
			{"declared_env_hash", a.DeclaredEnvHash, b.DeclaredEnvHash},
			{"dataset_manifests", a.DatasetManifests, b.DatasetManifests},
			{"base_weights", a.BaseWeightsSHA256, b.BaseWeightsSHA256},
			{"upstream_inputs", upstreamInputs(from.deps), upstreamInputs(to.deps)},
			{"upstream_runs", upstreamRuns(from.deps), upstreamRuns(to.deps)},
			{"gpus", len(a.GPUIDs), len(b.GPUIDs)},
			{"gpu_memory_mib", a.GPUMemoryMiB, b.GPUMemoryMiB},
			{"variant_revision", a.VariantRevision, b.VariantRevision},
		}
	}
	var diffs []domain.ConfigDiffEntry
	for _, field := range fields {
		left, err := diffValue(field.left)
		if err != nil {
			return nil, err
		}
		right, err := diffValue(field.right)
		if err != nil {
			return nil, err
		}
		if left != right {
			diffs = append(diffs, domain.ConfigDiffEntry{Field: field.name, Left: left, Right: right})
		}
	}
	return diffs, nil
}

func diffValue(value any) (string, error) {
	switch value := value.(type) {
	case string:
		return value, nil
	case *int:
		if value == nil {
			return "", nil
		}
		return strconv.Itoa(*value), nil
	default:
		encoded, err := domain.CanonicalJSON(value)
		return string(encoded), err
	}
}
