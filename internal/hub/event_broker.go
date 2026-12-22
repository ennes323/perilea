package hub

import (
	"sync"

	"github.com/ennes323/perilea/internal/domain"
	"github.com/ennes323/perilea/internal/transport"
)

type eventBroker struct {
	mu            sync.Mutex
	notifyByScope map[eventScope]map[chan struct{}]struct{}
}

type eventScope struct{ kind, id string }

func (b *eventBroker) subscribe(req transport.WaitEventRequest) (<-chan struct{}, func()) {
	ch := make(chan struct{}, 1)
	var keys []eventScope
	b.mu.Lock()
	defer b.mu.Unlock()
	for _, key := range []eventScope{{"exp", req.ExperimentID}, {"plan", req.PlanID}, {"run", req.RunID}} {
		if key.id != "" {
			keys = append(keys, key)
		}
	}
	if len(keys) == 0 {
		keys = append(keys, eventScope{})
	}
	for _, key := range keys {
		if b.notifyByScope[key] == nil {
			b.notifyByScope[key] = make(map[chan struct{}]struct{})
		}
		b.notifyByScope[key][ch] = struct{}{}
	}
	return ch, func() {
		b.mu.Lock()
		defer b.mu.Unlock()
		for _, key := range keys {
			delete(b.notifyByScope[key], ch)
			if len(b.notifyByScope[key]) == 0 {
				delete(b.notifyByScope, key)
			}
		}
	}
}

func (b *eventBroker) notify(run domain.Run) {
	b.mu.Lock()
	for _, key := range []eventScope{{}, {"exp", run.ExperimentID}, {"plan", run.CreatedByPlanID}, {"run", run.ID}} {
		for ch := range b.notifyByScope[key] {
			select {
			case ch <- struct{}{}:
			default:
			}
		}
	}
	b.mu.Unlock()
}
