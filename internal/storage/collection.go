package storage

import (
	"context"
	"errors"
	"time"

	"github.com/doug-martin/goqu/v9"

	"github.com/swarm-deploy/cron-controller/internal/domain"
)

const (
	artifactsTable         = "run_artifacts"
	fieldsTable            = "run_artifact_fields"
	attemptsColumn         = "collection_attempts"
	deadlineColumn         = "collection_deadline_utc"
	nextAttemptColumn      = "next_attempt_at_utc"
	collectionColumn       = "collection_status"
	collectionReasonColumn = "collection_reason"
)

// Task retrieves a saved task only if it belongs to the specified run.
func (s *Store) Task(ctx context.Context, runID, taskID string) (domain.RunTask, error) {
	var task domain.RunTask
	err := s.one(ctx, &task, dialect.From(tasksTable).Where(goqu.Ex{"run_id": runID, "task_id": taskID}))
	return task, err
}

// ClaimCollection atomically obtains one due task and persists its attempt and lease.
func (s *Store) ClaimCollection(
	ctx context.Context, now time.Time, lease, budget time.Duration, maxAttempts int,
) (domain.RunTask, error) {
	var task domain.RunTask
	claimed := false
	err := s.WithinTransaction(ctx, func(ctx context.Context) error {
		at := domain.At(now)
		if err := s.expireCollections(ctx, at, maxAttempts); err != nil {
			return err
		}
		ds := dialect.From(tasksTable).Where(
			goqu.C(collectionColumn).Eq(domain.CollectionPending), goqu.C("finished_at_utc").IsNotNull(),
			dueCollection(at), goqu.C(attemptsColumn).Lt(maxAttempts),
		).Order(goqu.C(nextAttemptColumn).Asc(), goqu.C("finished_at_utc").Asc(), goqu.C("task_id").Asc()).Limit(1)
		if err := s.one(ctx, &task, ds); err != nil {
			if errors.Is(err, ErrNotFound) {
				return nil
			}
			return err
		}
		claimed = true
		task.CollectionAttempts++
		if task.CollectionDeadline == nil {
			deadline := domain.At(now.Add(budget))
			task.CollectionDeadline = &deadline
		}
		nextAt := now.Add(lease)
		if task.CollectionDeadline.Before(nextAt) {
			nextAt = task.CollectionDeadline.Time
		}
		next := domain.At(nextAt)
		task.NextAttemptAt = &next
		return s.updateCollection(ctx, task)
	})
	if err == nil && !claimed {
		err = ErrNotFound
	}
	return task, err
}

func dueCollection(at domain.Timestamp) goqu.Expression {
	return goqu.Or(goqu.C(nextAttemptColumn).IsNull(), goqu.C(nextAttemptColumn).Lte(at))
}

func (s *Store) expireCollections(ctx context.Context, at domain.Timestamp, maxAttempts int) error {
	const expiryBatch = 16
	ds := dialect.From(tasksTable).Where(goqu.C(collectionColumn).Eq(domain.CollectionPending),
		dueCollection(at), goqu.Or(goqu.C(deadlineColumn).Lte(at), goqu.C(attemptsColumn).Gte(maxAttempts))).
		Limit(expiryBatch)
	var tasks []domain.RunTask
	if err := s.many(ctx, &tasks, ds); err != nil {
		return err
	}
	for _, task := range tasks {
		task.CollectionStatus = domain.CollectionUnavailable
		reason := "collection_budget_exhausted"
		task.CollectionReason = &reason
		task.NextAttemptAt = nil
		if err := s.FinishCollection(ctx, task); err != nil {
			return err
		}
	}
	return nil
}

// FinishCollection stores an attempt's outcome and updates the run's collection summary atomically.
func (s *Store) FinishCollection(ctx context.Context, task domain.RunTask) error {
	return s.WithinTransaction(ctx, func(ctx context.Context) error {
		current, err := s.Task(ctx, task.RunID, task.ID)
		if err != nil {
			return err
		}
		if current.CollectionStatus != domain.CollectionPending || current.CollectionAttempts != task.CollectionAttempts {
			return nil
		}
		if task.CollectionStatus == domain.CollectionUnavailable {
			hasArtifacts, lookupErr := s.taskHasArtifacts(ctx, task.ID)
			if lookupErr != nil {
				return lookupErr
			}
			if hasArtifacts {
				task.CollectionStatus = domain.CollectionPartial
			}
		}
		if saveErr := s.updateCollection(ctx, task); saveErr != nil {
			return saveErr
		}
		return s.RollupCollection(ctx, task.RunID)
	})
}

func (s *Store) updateCollection(ctx context.Context, task domain.RunTask) error {
	fields := goqu.Record{
		collectionColumn: task.CollectionStatus, collectionReasonColumn: task.CollectionReason,
		attemptsColumn: task.CollectionAttempts, nextAttemptColumn: task.NextAttemptAt,
		deadlineColumn: task.CollectionDeadline,
		"rules_source": task.RulesSource, "rules_json": task.RulesJSON, "tty": task.TTY,
	}
	return s.exec(ctx, dialect.Update(tasksTable).Set(fields).Where(goqu.C("task_id").Eq(task.ID)).Prepared(true))
}

func (s *Store) taskHasArtifacts(ctx context.Context, taskID string) (bool, error) {
	var found string
	query := dialect.From(artifactsTable).Select("artifact_id").Where(goqu.C("task_id").Eq(taskID)).Limit(1)
	err := s.one(ctx, &found, query)
	if errors.Is(err, ErrNotFound) {
		return false, nil
	}
	return err == nil, err
}

// RollupCollection rebuilds the run-level summary from observed tasks.
func (s *Store) RollupCollection(ctx context.Context, runID string) error {
	tasks, err := s.RunTasks(ctx, runID)
	if err != nil || len(tasks) == 0 {
		return err
	}
	state, reason := rollup(tasks)
	return s.exec(ctx, dialect.Update(runsTable).Set(goqu.Record{collectionColumn: state, collectionReasonColumn: reason}).
		Where(goqu.C("run_id").Eq(runID)).Prepared(true))
}

func rollup(tasks []domain.RunTask) (domain.CollectionStatus, *string) {
	states := make(map[domain.CollectionStatus]*string)
	for _, task := range tasks {
		if _, seen := states[task.CollectionStatus]; !seen || states[task.CollectionStatus] == nil {
			states[task.CollectionStatus] = task.CollectionReason
		}
	}
	if _, pending := states[domain.CollectionPending]; pending {
		return domain.CollectionPending, nil
	}
	if reason, partial := states[domain.CollectionPartial]; partial {
		return domain.CollectionPartial, reason
	}
	_, collected := states[domain.CollectionCollected]
	if reason, unavailable := states[domain.CollectionUnavailable]; unavailable && collected {
		return domain.CollectionPartial, reason
	}
	for _, state := range []domain.CollectionStatus{
		domain.CollectionInvalid, domain.CollectionUnavailable, domain.CollectionCollected,
		domain.CollectionDisabled, domain.CollectionNotStarted,
	} {
		if reason, exists := states[state]; exists {
			return state, reason
		}
	}
	return domain.CollectionUnavailable, nil
}

// CloseUnobservedCollection closes pending collection for released runs lacking terminal evidence.
func (s *Store) CloseUnobservedCollection(ctx context.Context, run domain.Run) error {
	const reason = "terminal_task_observation_missing"
	if run.HoldsSlot || run.CollectionStatus == domain.CollectionNotStarted {
		return nil
	}
	if err := s.exec(ctx, dialect.Update(tasksTable).Set(goqu.Record{
		collectionColumn: domain.CollectionUnavailable, collectionReasonColumn: reason,
	}).Where(goqu.Ex{
		"run_id": run.ID, collectionColumn: domain.CollectionPending, "finished_at_utc": nil,
	}).Prepared(true)); err != nil {
		return err
	}
	tasks, err := s.RunTasks(ctx, run.ID)
	if err != nil {
		return err
	}
	if len(tasks) != 0 {
		return s.RollupCollection(ctx, run.ID)
	}
	return s.exec(ctx, dialect.Update(runsTable).Set(goqu.Record{
		collectionColumn: domain.CollectionUnavailable, collectionReasonColumn: reason,
	}).Where(goqu.Ex{"run_id": run.ID, collectionColumn: domain.CollectionPending}).Prepared(true))
}
