package hub

import (
	"context"

	"github.com/ennes323/perilea/internal/domain"
	"github.com/ennes323/perilea/internal/gitstore"
	"github.com/ennes323/perilea/internal/store"
	"github.com/ennes323/perilea/internal/transport"
)

type researchService struct {
	store    *store.Store
	git      *gitstore.Store
	home     string
	evidence *evidenceCache
	inputs   *conclusionInputs // only for transactional comparisons
}

func (h *Hub) research() *researchService {
	return &researchService{store: h.store, git: h.git, home: h.cfg.HubHome, evidence: &h.evidence}
}

func (h *Hub) Compare(ctx context.Context, req transport.CompareRequest) (domain.CompareReport, error) {
	return h.research().Compare(ctx, req)
}

func (h *Hub) Brief(ctx context.Context, req transport.BriefRequest) (domain.BriefReport, error) {
	return h.research().Brief(ctx, req)
}

func (h *Hub) Diff(ctx context.Context, req transport.DiffRequest) (domain.DiffReport, error) {
	return h.research().Diff(ctx, req)
}
