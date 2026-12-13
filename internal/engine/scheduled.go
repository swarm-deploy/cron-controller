package engine

import (
	"context"
	"time"

	"github.com/swarm-deploy/cron-controller/internal/domain"
	"github.com/swarm-deploy/cron-controller/internal/schedule"
)

func (e *Engine) processDue(ctx context.Context, launch bool) error {
	jobs, readErr := e.store.DueJobs(ctx, e.now())
	if readErr != nil {
		return readErr
	}
	for _, job := range jobs {
		if err := e.processJobDue(ctx, job, launch); err != nil {
			return err
		}
	}
	return nil
}

func (e *Engine) processJobDue(ctx context.Context, job domain.Job, launch bool) error {
	now := e.now()
	parsed, err := schedule.Parse(job.ScheduleExpr, job.EffectiveTZ)
	if err != nil {
		return err
	}
	if now.Sub(job.NextDueAt.Time) >= dueTolerance {
		return e.recordMissed(ctx, job, parsed, now)
	}
	if !launch {
		return nil
	}
	run, err := e.reserveScheduled(ctx, job, parsed, now)
	if err != nil || !run.HoldsSlot {
		if err == nil && run.Status == domain.Skipped && e.options.Metrics != nil {
			e.options.Metrics.Skipped(string(value(run.Reason)))
		}
		return err
	}
	_, err = e.dispatch(ctx, job, run, nil)
	return err
}

func (e *Engine) reserveScheduled(
	ctx context.Context, job domain.Job, parsed schedule.Schedule, now time.Time,
) (domain.Run, error) {
	var run domain.Run
	err := e.store.WithinTransaction(ctx, func(ctx context.Context) error {
		at := *job.NextDueAt
		job.NextDueAt, job.UpdatedAt = atOrNil(parsed.Next(at.Time)), domain.At(now)
		if err := e.store.SaveJob(ctx, job); err != nil {
			return err
		}
		if _, err := e.store.RunForDue(ctx, job.ID, at); !isMissing(err) {
			return err
		}
		run = newRun(job, value(job.CurrentServiceID), domain.Scheduler, now)
		run.ScheduledAt = &at
		holder, err := e.store.Holder(ctx, job.ID)
		switch {
		case err == nil:
			e.finish(&run, domain.Finished, domain.Skipped, occupied(holder).Code)
			run.BlockingRunID = &holder.ID
			noCollection(&run, occupied(holder).Code)
		case !isMissing(err):
			return err
		}
		return e.store.InsertRun(ctx, run)
	})
	return run, err
}

func (e *Engine) recordMissed(ctx context.Context, job domain.Job, parsed schedule.Schedule, now time.Time) error {
	due := parsed.EnumerateDue(job.NextDueAt.Add(-time.Nanosecond), now, maxMissed)
	due = trimMissed(due, e.cutoff(now))
	return e.store.WithinTransaction(ctx, func(ctx context.Context) error {
		for _, at := range due.Individual {
			if err := e.insertMissed(ctx, job, now, domain.At(at)); err != nil {
				return err
			}
		}
		if due.GapCount > 0 {
			event := newAudit(job.ID, "", "schedule_gap", domain.Scheduler, now)
			event.GapFrom, event.GapTo, event.GapCount = atOrNil(due.GapFrom), atOrNil(due.GapTo), &due.GapCount
			if err := e.store.InsertAudit(ctx, event); err != nil {
				return err
			}
		}
		job.NextDueAt, job.UpdatedAt = atOrNil(parsed.Next(now)), domain.At(now)
		return e.store.SaveJob(ctx, job)
	})
}

func trimMissed(due schedule.Due, cutoff time.Time) schedule.Due {
	for len(due.Individual) > 0 && due.Individual[0].Before(cutoff) {
		at := due.Individual[0]
		if due.GapCount == 0 {
			due.GapFrom = at
		}
		due.GapTo = at
		due.GapCount++
		due.Individual = due.Individual[1:]
	}
	return due
}

func (e *Engine) insertMissed(ctx context.Context, job domain.Job, now time.Time, at domain.Timestamp) error {
	if _, err := e.store.RunForDue(ctx, job.ID, at); !isMissing(err) {
		return err
	}
	run := newRun(job, value(job.CurrentServiceID), domain.Scheduler, now)
	run.ScheduledAt = &at
	e.finish(&run, domain.Finished, domain.Missed, domain.Expired)
	noCollection(&run, domain.Expired)
	return e.store.InsertRun(ctx, run)
}
