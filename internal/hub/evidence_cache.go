package hub

import (
	"sync"

	"github.com/ennes323/perilea/internal/domain"
)

const maxCachedEvidence = 256

type evidenceCache struct {
	mu    sync.Mutex
	byID  map[string]domain.CompareEvidence
	order []string
}

func (c *evidenceCache) put(ev domain.CompareEvidence) {
	if ev.EvidenceID == "" {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.byID == nil {
		c.byID = make(map[string]domain.CompareEvidence)
	}
	if _, exists := c.byID[ev.EvidenceID]; !exists {
		if len(c.order) >= maxCachedEvidence {
			evict := c.order[0]
			c.order = c.order[1:]
			delete(c.byID, evict)
		}
		c.order = append(c.order, ev.EvidenceID)
	}
	c.byID[ev.EvidenceID] = ev
}

func (c *evidenceCache) get(id string) (domain.CompareEvidence, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	ev, ok := c.byID[id]
	return ev, ok
}
