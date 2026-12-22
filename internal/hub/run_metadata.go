package hub

import (
	"errors"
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
	s.mu.Lock()
	defer s.mu.Unlock()
	if meta, ok := s.byID[runID]; ok {
		return meta, true, nil
	}
	data, err := os.ReadFile(s.path(runID))
	if errors.Is(err, os.ErrNotExist) {
		data, err = os.ReadFile(filepath.Join(s.home, "runs", runID, "dispatch_meta.json"))
	}
	if errors.Is(err, os.ErrNotExist) {
		return runMetadata{}, false, nil
	}
	if err != nil {
		return runMetadata{}, false, err
	}
	var meta runMetadata
	if err := domain.UnmarshalJSONNumbers(data, &meta); err != nil {
		return runMetadata{}, false, err
	}
	s.byID[runID] = meta
	return meta, true, nil
}
