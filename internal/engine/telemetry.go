package engine

import (
	"context"
	"time"

	"github.com/swarm-deploy/cron-controller/internal/domain"
)

// LastReconcile returns the time of the last successful scheduler pass.
func (e *Engine) LastReconcile() time.Time {
	if at := e.lastReconcile.Load(); at != nil {
		return *at
	}
	return time.Time{}
}

func (e *Engine) reconciled(ctx context.Context, observationFailed bool) {
	e.refreshJobMetrics(ctx)
	if observationFailed || !e.discoveryOK.Load() {
		return
	}
	at := e.now()
	e.lastReconcile.Store(&at)
	if e.options.Metrics != nil {
		e.options.Metrics.Reconciled(at)
	}
}

func (e *Engine) refreshJobMetrics(ctx context.Context) {
	if e.options.Metrics == nil {
		return
	}
	jobs, err := e.store.Jobs(ctx)
	if err != nil {
		return
	}
	held, err := e.store.HeldRuns(ctx)
	if err != nil {
		return
	}
	reasons := make(map[string]string, len(jobs))
	for _, job := range jobs {
		if job.ServiceExists && job.Active {
			reasons[job.ID] = string(value(job.SpecError))
		}
	}
	for _, run := range held {
		if reason, exists := reasons[run.JobID]; exists && reason == "" && run.Status == domain.Unknown {
			reasons[run.JobID] = string(domain.PreviousUncertain)
		}
	}
	e.options.Metrics.Jobs(reasons)
}
