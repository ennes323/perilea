package hub

import (
	"context"
	"log/slog"
	"sync"

	"github.com/ennes323/perilea/internal/domain"
	"github.com/ennes323/perilea/internal/transport"
)

type outputCollector struct {
	mu      sync.Mutex
	wg      sync.WaitGroup
	workers int
	runs    map[string]*pendingRunOutputs
	queue   []*pendingRunOutputs
}

type pendingRunOutputs struct {
	node       domain.Node
	report     transport.WorkerRunReport
	done       chan struct{}
	err        error
	background bool
}

func (c *outputCollector) enqueue(daemon context.Context, pending []pendingRunOutputs, background bool, collect func(*pendingRunOutputs) error) []*pendingRunOutputs {
	const maxCollectors = 4
	c.mu.Lock()
	defer c.mu.Unlock()
	if daemon.Err() != nil {
		return nil
	}
	var jobs []*pendingRunOutputs
	for _, report := range pending {
		job := c.runs[report.report.RunID]
		if job == nil {
			report.done = make(chan struct{})
			report.background = background
			job = &report
			c.runs[job.report.RunID] = job
			c.queue = append(c.queue, job)
		}
		if !background {
			jobs = append(jobs, job)
		}
	}
	for count := min(len(c.queue), maxCollectors-c.workers); count > 0; count-- {
		c.workers++
		c.wg.Go(func() { c.work(daemon, collect) })
	}
	return jobs
}

func (c *outputCollector) work(daemon context.Context, collect func(*pendingRunOutputs) error) {
	for {
		c.mu.Lock()
		if len(c.queue) == 0 {
			c.workers--
			c.queue = nil
			c.mu.Unlock()
			return
		}
		job := c.queue[0]
		c.queue[0] = nil
		c.queue = c.queue[1:]
		c.mu.Unlock()

		// Collection can acquire reconcileMu, so release mu before calling it.
		job.err = collect(job)
		if job.err != nil && job.background && daemon.Err() == nil {
			slog.Warn("Hub output collection failed", "error", job.err)
		}
		c.mu.Lock()
		delete(c.runs, job.report.RunID)
		close(job.done)
		c.mu.Unlock()
	}
}

func (c *outputCollector) isCollecting(runID string) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.runs[runID] != nil
}

func (c *outputCollector) syncRegistration() {
	c.mu.Lock()
	c.mu.Unlock()
}

func (c *outputCollector) wait() {
	c.wg.Wait()
}
