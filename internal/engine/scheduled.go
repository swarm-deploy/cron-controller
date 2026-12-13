package engine

import (
	"context"
	"sync/atomic"
	"time"

	"github.com/swarm-deploy/cron-controller/internal/domain"
	"github.com/swarm-deploy/cron-controller/internal/schedule"
)

func (e *Engine) processDue(ctx context.Context, launch bool, obsFailed *atomic.Bool) error {
	jobs, readErr := e.store.DueJobs(ctx, e.now())
	if readErr != nil {
		return readErr
	}
	for _, job := range jobs {
		if err := e.processJobDue(ctx, job, launch, obsFailed); err != nil {
			return err
		}
	}
	return nil
}

func (e *Engine) processJobDue(ctx context.Context, job domain.Job, launch bool, obsFailed *atomic.Bool) error {
	fresh, err := e.store.Job(ctx, job.ID)
	if isMissing(err) {
		return nil
	}
	if err != nil {
		return err
	}
	job = fresh
	if !hasValidSchedule(job) || job.NextDueAt == nil {
		return nil
	}
	now := e.now()
	parsed, err := schedule.Parse(job.ScheduleExpr, job.EffectiveTZ)
	if err != nil {
		return err
	}
	if now.Sub(job.NextDueAt.Time) >= dueTolerance {
		updated, missedErr := e.recordMissed(ctx, job, parsed, now)
		if missedErr != nil {
			return missedErr
		}
		job = updated
		now = e.now()
		if !hasValidSchedule(job) || job.NextDueAt == nil || job.NextDueAt.After(now) ||
			now.Sub(job.NextDueAt.Time) >= dueTolerance {
			return nil
		}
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
	serviceID := run.ServiceID
	job.CurrentServiceID = &serviceID
	_, err = e.dispatch(ctx, job, run, nil, obsFailed)
	return err
}

func (e *Engine) reserveScheduled(
	ctx context.Context, job domain.Job, parsed schedule.Schedule, now time.Time,
) (domain.Run, error) {
	var run domain.Run
	err := e.store.WithinTransaction(ctx, func(ctx context.Context) error {
		current, err := e.store.Job(ctx, job.ID)
		if isMissing(err) || (err == nil && (!hasValidSchedule(current) || current.NextDueAt == nil ||
			current.NextDueAt.After(now) || now.Sub(current.NextDueAt.Time) >= dueTolerance)) {
			return nil
		}
		if err != nil {
			return err
		}
		at := *current.NextDueAt
		current.NextDueAt, current.UpdatedAt = atOrNil(parsed.Next(at.Time)), domain.At(now)
		if saveErr := e.store.SaveJob(ctx, current); saveErr != nil {
			return saveErr
		}
		if _, dueErr := e.store.RunForDue(ctx, current.ID, at); !isMissing(dueErr) {
			return dueErr
		}
		run = newRun(current, value(current.CurrentServiceID), domain.Scheduler, now)
		run.ScheduledAt = &at
		if current.SpecError != nil {
			e.finish(&run, domain.Finished, domain.Skipped, *current.SpecError)
			noCollection(&run, *current.SpecError)
			return e.store.InsertRun(ctx, run)
		}
		holder, holderErr := e.store.Holder(ctx, current.ID)
		switch {
		case holderErr == nil:
			e.finish(&run, domain.Finished, domain.Skipped, occupied(holder).Code)
			run.BlockingRunID = &holder.ID
			noCollection(&run, occupied(holder).Code)
		case !isMissing(holderErr):
			return holderErr
		}
		return e.store.InsertRun(ctx, run)
	})
	return run, err
}

func (e *Engine) recordMissed(
	ctx context.Context, job domain.Job, parsed schedule.Schedule, now time.Time,
) (domain.Job, error) {
	expiredAt := now.Add(-dueTolerance)
	var updated domain.Job
	err := e.store.WithinTransaction(ctx, func(ctx context.Context) error {
		current, err := e.store.Job(ctx, job.ID)
		if isMissing(err) || (err == nil && (!hasValidSchedule(current) || current.NextDueAt == nil ||
			now.Sub(current.NextDueAt.Time) < dueTolerance)) {
			updated = current
			return nil
		}
		if err != nil {
			return err
		}
		due := parsed.EnumerateDue(current.NextDueAt.Add(-time.Nanosecond), expiredAt, maxMissed)
		due = trimMissed(due, e.cutoff(now))
		for _, at := range due.Individual {
			if insertErr := e.insertMissed(ctx, current, now, domain.At(at)); insertErr != nil {
				return insertErr
			}
		}
		if due.GapCount > 0 {
			event := newAudit(current.ID, "", "schedule_gap", domain.Scheduler, now)
			event.GapFrom, event.GapTo, event.GapCount = atOrNil(due.GapFrom), atOrNil(due.GapTo), &due.GapCount
			if auditErr := e.store.InsertAudit(ctx, event); auditErr != nil {
				return auditErr
			}
		}
		current.NextDueAt, current.UpdatedAt = atOrNil(parsed.Next(expiredAt)), domain.At(now)
		if saveErr := e.store.SaveJob(ctx, current); saveErr != nil {
			return saveErr
		}
		updated = current
		return nil
	})
	return updated, err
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
