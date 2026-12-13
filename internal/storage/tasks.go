package storage

import (
	"context"

	"github.com/doug-martin/goqu/v9"

	"github.com/swarm-deploy/cron-controller/internal/domain"
)

const tasksTable = "run_tasks"

// RunTasks lists confirmed task observations for one run.
func (s *Store) RunTasks(ctx context.Context, runID string) ([]domain.RunTask, error) {
	var tasks []domain.RunTask
	err := s.many(ctx, &tasks, dialect.From(tasksTable).Where(goqu.C("run_id").Eq(runID)).
		Order(goqu.C("created_at_utc").Asc(), goqu.C("task_id").Asc()))
	return tasks, err
}

// TaskOwner retrieves the run to which a task was previously attributed.
func (s *Store) TaskOwner(ctx context.Context, taskID string) (string, error) {
	var runID string
	ds := dialect.From(tasksTable).Select("run_id").Where(goqu.C("task_id").Eq(taskID))
	err := s.one(ctx, &runID, ds)
	return runID, err
}

// SaveTask records a task or refreshes observations for its original run.
func (s *Store) SaveTask(ctx context.Context, task domain.RunTask) error {
	var runID string
	ds := dialect.From(tasksTable).Select("run_id").Where(goqu.C("task_id").Eq(task.ID))
	return s.WithinTransaction(ctx, func(ctx context.Context) error {
		if err := s.one(ctx, &runID, ds); err != nil {
			if err == ErrNotFound {
				return s.exec(ctx, dialect.Insert(tasksTable).Rows(task).Prepared(true))
			}
			return err
		}
		if runID != task.RunID {
			return &domain.OperationError{Kind: domain.ErrConflict, Code: domain.TaskUncertain}
		}
		return s.updateTask(ctx, task)
	})
}

func (s *Store) updateTask(ctx context.Context, task domain.RunTask) error {
	fields := goqu.Record{
		"desired_state": task.DesiredState, "state": task.State, "tty": task.TTY,
		"node_id": task.NodeID, "node_os": task.NodeOS, "node_arch": task.NodeArch,
		"exit_code": task.ExitCode, "error_message": task.ErrorMessage,
		"started_at_utc": task.StartedAt, "finished_at_utc": task.FinishedAt,
	}
	if task.CollectionStatus == domain.CollectionNotStarted {
		fields["collection_status"] = task.CollectionStatus
		fields["collection_reason"] = task.CollectionReason
	}
	return s.exec(ctx, dialect.Update(tasksTable).Set(fields).Where(goqu.C("task_id").Eq(task.ID)).Prepared(true))
}
