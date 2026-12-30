package hub

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"

	"github.com/ennes323/perilea/internal/domain"
	"github.com/ennes323/perilea/internal/transport"
)

type runMetadataStore struct {
	mu   sync.Mutex
	home string
	byID map[string]runMetadata
}

type runMetadata struct {
	// Reconstructed from the saved plan for each pass, never from a sidecar.
	planScoped            bool
	external              map[string]domain.SavedPlanExternalInput
	Spec                  transport.RunSpec       `json:"spec"`
	EnvSpec               *domain.EnvSpec         `json:"env_spec,omitempty"`
	Datasets              []domain.DatasetSpec    `json:"datasets,omitempty"`
	GPUsRequired          int                     `json:"gpus_required"`
	GPUMemoryMiB          int64                   `json:"gpu_memory_mib,omitempty"`
	GPUPacking            domain.GPUPackingPolicy `json:"gpu_packing,omitempty"`
	AllowedNodes          []string                `json:"allowed_nodes,omitempty"`
	PreferSameNodeForDeps bool                    `json:"prefer_same_node_for_deps,omitempty"`
}

func (s *runMetadataStore) path(runID string) string {
	return filepath.Join(s.home, "meta", runID+".json")
}

func (s *runMetadataStore) save(runID string, meta runMetadata) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := writeHubJSON(s.path(runID), meta); err != nil {
		return err
	}
	s.byID[runID] = meta
	return nil
}

func (s *runMetadataStore) remove(runID string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.byID, runID)
	err := os.Remove(s.path(runID))
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	return err
}

func (s *runMetadataStore) load(runID string) (runMetadata, bool, error) {
	return s.loadCached(runID, true)
}

func (s *runMetadataStore) loadCached(runID string, cache bool) (runMetadata, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if meta, ok := s.byID[runID]; ok {
		return meta, true, nil
	}
	data, err := os.ReadFile(s.path(runID))
	if errors.Is(err, os.ErrNotExist) {
		return runMetadata{}, false, nil
	}
	if err != nil {
		return runMetadata{}, false, err
	}
	meta, err := decodeRunMetadata(data)
	if err != nil {
		return runMetadata{}, false, err
	}
	if cache {
		s.byID[runID] = meta
	}
	return meta, true, nil
}

func decodeRunMetadata(data []byte) (runMetadata, error) {
	// Both fields are always encoded, including zero. An empty JSON object
	// must not silently turn into a valid CPU-only dispatch.
	meta := runMetadata{GPUsRequired: -1, Spec: transport.RunSpec{StallTimeoutSeconds: -1}}
	if err := domain.UnmarshalJSONNumbers(data, &meta); err != nil {
		return runMetadata{}, fmt.Errorf("decode dispatch metadata: %w", err)
	}
	if meta.GPUsRequired < 0 || meta.GPUMemoryMiB < 0 || meta.Spec.StallTimeoutSeconds < 0 || meta.GPUPacking != "" && !meta.GPUPacking.Valid() {
		return runMetadata{}, fmt.Errorf("%w: incomplete or invalid dispatch metadata", domain.ErrPrecondition)
	}
	return meta, nil
}

// Older Hubs wrote metadata alongside collected results. Never trust a
// registered result as control data, even when it parses as metadata.
func (h *Hub) legacyRunMetadata(runID string) (runMetadata, bool, error) {
	path := filepath.Join(h.metadata.home, "runs", runID, "dispatch_meta.json")
	if _, err := os.Stat(path); errors.Is(err, os.ErrNotExist) {
		return runMetadata{}, false, nil
	} else if err != nil {
		return runMetadata{}, false, err
	}
	locations, err := h.store.ListArtifactLocationsByRun(h.daemonCtx, runID)
	if err != nil {
		return runMetadata{}, false, err
	}
	for _, copies := range locations {
		for _, loc := range copies {
			if loc.LocationKind == domain.ArtifactLocationKindHub && loc.AbsPath == path {
				return runMetadata{}, false, nil
			}
		}
	}
	data, err := os.ReadFile(path)
	if err != nil {
		return runMetadata{}, false, err
	}
	meta, err := decodeRunMetadata(data)
	return meta, err == nil, err
}

// Health checks can operate on partial observations. Dispatch and replay
// require the submitted inputs or a reconstructible saved plan.
func (h *Hub) dispatchMetadata(ctx context.Context, run domain.Run, plan domain.Plan, cache planSpecs) (runMetadata, error) {
	if run.CreatedByPlanID != "" {
		return h.runMetadataForPass(ctx, run, plan, cache)
	}
	meta, known, err := h.loadRunMetadata(run.ID)
	if err != nil {
		return runMetadata{}, err
	}
	if !known {
		return runMetadata{}, fmt.Errorf("%w: dispatch metadata unavailable", domain.ErrPrecondition)
	}
	return meta, nil
}
