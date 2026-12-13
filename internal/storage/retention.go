package storage

import (
	"context"
	"time"

	"github.com/doug-martin/goqu/v9"

	"github.com/swarm-deploy/cron-controller/internal/domain"
)

// RetentionCleanup removes old history, preserving held runs, unfinished collection,
// and the entire rerun ancestry of every retained run.
func (s *Store) RetentionCleanup(ctx context.Context, cutoff time.Time) error {
	return s.WithinTransaction(ctx, func(ctx context.Context) error {
		at := domain.At(cutoff)
		if err := s.deleteOldRuns(ctx, at); err != nil {
			return err
		}
		return s.exec(ctx, dialect.Delete(auditTable).Where(
			goqu.C("created_at_utc").Lt(at), goqu.C("run_id").IsNull(),
		).Prepared(true))
	})
}

func (s *Store) deleteOldRuns(ctx context.Context, cutoff domain.Timestamp) error {
	const retained = "retained"
	roots := dialect.From(runsTable).Select("run_id", "rerun_of").Where(goqu.Or(
		goqu.C("created_at_utc").Gte(cutoff),
		goqu.C("holds_slot").IsTrue(),
		goqu.C("collection_status").Eq(domain.CollectionPending),
		goqu.L("EXISTS ?", dialect.From(tasksTable).Select(goqu.C("task_id")).Where(
			goqu.T(tasksTable).Col("run_id").Eq(goqu.T(runsTable).Col("run_id")),
			goqu.C("collection_status").Eq(domain.CollectionPending),
		)),
	))
	runs := goqu.T(runsTable)
	parents := dialect.From(runs).Select(runs.Col("run_id"), runs.Col("rerun_of")).
		Join(goqu.T(retained), goqu.On(goqu.T(retained).Col("rerun_of").Eq(runs.Col("run_id"))))
	// Place the recursive CTE on the subquery so SQLite applies it to the whole deletion.
	preserved := dialect.From(retained).Select("run_id").WithRecursive(retained, roots.Union(parents))
	return s.exec(ctx, dialect.Delete(runsTable).Where(goqu.C("run_id").NotIn(preserved)).Prepared(true))
}
