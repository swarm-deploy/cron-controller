package storage

import (
	"context"

	"github.com/doug-martin/goqu/v9"

	"github.com/swarm-deploy/cron-controller/internal/domain"
)

const runsTable = "runs"

// Run retrieves a run by its stable ID.
func (s *Store) Run(ctx context.Context, id string) (domain.Run, error) {
	return s.findRun(ctx, goqu.C("run_id").Eq(id))
}

// RunByKey retrieves a run accepted under an idempotency key.
func (s *Store) RunByKey(ctx context.Context, key string) (domain.Run, error) {
	return s.findRun(ctx, goqu.C("idempotency_key").Eq(key))
}

// RunForDue retrieves the existing record for a job's scheduled occurrence.
func (s *Store) RunForDue(ctx context.Context, jobID string, at domain.Timestamp) (domain.Run, error) {
	return s.findRun(ctx, goqu.Ex{"job_id": jobID, "scheduled_at_utc": at})
}

// Holder retrieves the run that currently owns the job slot.
func (s *Store) Holder(ctx context.Context, jobID string) (domain.Run, error) {
	return s.findRun(ctx, goqu.Ex{"job_id": jobID, "holds_slot": true})
}

// HeldRuns lists all recovery candidates, independently of job schedule state.
func (s *Store) HeldRuns(ctx context.Context) ([]domain.Run, error) {
	var runs []domain.Run
	err := s.many(ctx, &runs, dialect.From(runsTable).Where(goqu.C("holds_slot").IsTrue()).
		Order(goqu.C("created_at_utc").Asc()))
	return runs, err
}

func (s *Store) findRun(ctx context.Context, where goqu.Expression) (domain.Run, error) {
	var run domain.Run
	err := s.one(ctx, &run, dialect.From(runsTable).Where(where))
	return run, err
}

// InsertRun records a run. SQLite enforces the slot and occurrence constraints.
func (s *Store) InsertRun(ctx context.Context, run domain.Run) error {
	return s.exec(ctx, dialect.Insert(runsTable).Rows(run).Prepared(true))
}

// SaveRun updates the run's execution state without changing its collection progress.
func (s *Store) SaveRun(ctx context.Context, run domain.Run) error {
	fields := goqu.Record{
		"stage": run.Stage, "status": run.Status, "holds_slot": run.HoldsSlot, "reason": run.Reason,
		"ever_unknown":      run.EverUnknown,
		"spec_summary_json": run.SpecSummaryJSON, "service_version_before": run.ServiceVersionBefore,
		"schedule_expr": run.ScheduleExpr, "effective_tz": run.EffectiveTZ,
		"expected_force_update": run.ExpectedForceUpdate, "previous_task_id": run.PreviousTaskID,
		"started_at_utc": run.StartedAt, "finished_at_utc": run.FinishedAt, "updated_at_utc": run.UpdatedAt,
	}
	if run.CollectionStatus == domain.CollectionNotStarted {
		fields["collection_status"] = run.CollectionStatus
		fields["collection_reason"] = run.CollectionReason
	}
	return s.exec(ctx, dialect.Update(runsTable).Set(fields).Where(goqu.C("run_id").Eq(run.ID)).Prepared(true))
}
