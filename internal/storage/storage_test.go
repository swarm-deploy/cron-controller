package storage

import (
	"context"
	"path/filepath"
	"testing"
	"time"

	"github.com/doug-martin/goqu/v9"
	"github.com/jmoiron/sqlx"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/swarm-deploy/cron-controller/internal/domain"
)

func newTestStore(t *testing.T) *Store {
	t.Helper()
	path := filepath.Join(t.TempDir(), "controller with space.db")
	lock, err := AcquireLock(path)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, lock.Close()) })
	store, err := Open(t.Context(), path)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, store.Close()) })
	return store
}

func TestLockContention(t *testing.T) {
	path := filepath.Join(t.TempDir(), "controller.db")
	first, err := AcquireLock(path)
	require.NoError(t, err)
	result := make(chan error, 1)
	go func() {
		second, err := AcquireLock(path)
		if second != nil {
			err = second.Close()
		}
		result <- err
	}()
	select {
	case err := <-result:
		require.ErrorIs(t, err, ErrLockContention)
	case <-time.After(time.Second):
		assert.Fail(t, "second flock waited for the lock")
	}
	require.NoError(t, first.Close())
	second, err := AcquireLock(path)
	require.NoError(t, err)
	require.NoError(t, second.Close())
}

func TestSQLiteConnectionOptions(t *testing.T) {
	store := newTestStore(t)
	for _, tc := range []struct {
		name string
		db   *sqlx.DB
		size int
	}{
		{"writer", store.writer, 1}, {"reader", store.reader, 4},
	} {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.size, tc.db.Stats().MaxOpenConnections)
			for range tc.size {
				conn, err := tc.db.Connx(t.Context())
				require.NoError(t, err)
				t.Cleanup(func() { require.NoError(t, conn.Close()) })
				for _, setting := range []struct {
					table, value string
					want         int
				}{
					{"pragma_foreign_keys()", "foreign_keys", 1},
					{"pragma_busy_timeout()", "timeout", 5000},
					{"pragma_synchronous()", "synchronous", 2},
				} {
					stmt, args, err := dialect.From(goqu.L(setting.table)).Select(setting.value).Prepared(true).ToSQL()
					require.NoError(t, err)
					rows, err := conn.QueryxContext(t.Context(), stmt, args...)
					require.NoError(t, err)
					require.True(t, rows.Next())
					var actual int
					require.NoError(t, rows.Scan(&actual))
					require.NoError(t, rows.Close())
					assert.Equal(t, setting.want, actual, setting.table)
				}
			}
		})
	}
}

func TestBindingAndUniqueRunConstraints(t *testing.T) {
	store := newTestStore(t)
	ctx := t.Context()
	now := time.Now().UTC()
	require.NoError(t, store.BindCluster(ctx, "origin", now))
	require.NoError(t, store.BindCluster(ctx, "origin", now.Add(time.Hour)))
	require.ErrorIs(t, store.BindCluster(ctx, "another", now), ErrClusterMismatch)
	job := testJob(t, store, now)
	at := domain.At(now)
	run := testRun(job, "first", at)
	run.HoldsSlot, run.ScheduledAt = true, &at
	require.NoError(t, store.InsertRun(ctx, run))
	for _, tc := range []struct {
		name string
		edit func(*domain.Run)
	}{
		{"slot", func(r *domain.Run) { r.ScheduledAt = nil }},
		{"due", func(r *domain.Run) { r.HoldsSlot = false }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			duplicate := run
			duplicate.ID = "duplicate-" + tc.name
			tc.edit(&duplicate)
			assert.Error(t, store.InsertRun(ctx, duplicate))
		})
	}
	holder, err := store.Holder(ctx, job.ID)
	require.NoError(t, err)
	assert.Equal(t, run, holder)
	require.ErrorIs(t, store.WithinTransaction(ctx, func(ctx context.Context) error {
		run.HoldsSlot = false
		require.NoError(t, store.SaveRun(ctx, run))
		return ErrClusterMismatch
	}), ErrClusterMismatch)
	holder, err = store.Holder(ctx, job.ID)
	require.NoError(t, err)
	assert.True(t, holder.HoldsSlot)
}

func TestRetentionPreservesAncestryAndCascades(t *testing.T) {
	store := newTestStore(t)
	ctx := t.Context()
	now := time.Now().UTC()
	old := domain.At(now.AddDate(0, 0, -20))
	job := testJob(t, store, old.Time)
	for _, tc := range []struct {
		id, parent string
		edit       func(*domain.Run)
	}{
		{"ancestor", "", nil},
		{"parent", "ancestor", nil},
		{"child", "parent", func(r *domain.Run) { r.CreatedAt = domain.At(now) }},
		{"pending", "", func(r *domain.Run) { r.CollectionStatus = domain.CollectionPending }},
		{"held", "", func(r *domain.Run) { r.HoldsSlot = true }},
		{"remove_parent", "", nil},
		{"remove_child", "remove_parent", nil},
	} {
		run := testRun(job, tc.id, old)
		if tc.parent != "" {
			run.RerunOf = &tc.parent
		}
		if tc.edit != nil {
			tc.edit(&run)
		}
		require.NoError(t, store.InsertRun(ctx, run))
	}
	addArtifact(t, store, old, "remove_child")
	require.NoError(t, store.RetentionCleanup(ctx, now.AddDate(0, 0, -10)))
	for _, id := range []string{"ancestor", "parent", "child", "pending", "held"} {
		run, err := store.Run(ctx, id)
		require.NoError(t, err)
		assert.Equal(t, id, run.ID)
	}
	for _, id := range []string{"remove_parent", "remove_child"} {
		_, err := store.Run(ctx, id)
		require.ErrorIs(t, err, ErrNotFound)
	}
	for _, table := range []string{"run_tasks", "run_artifacts", "run_artifact_fields"} {
		var n int
		require.NoError(t, store.one(ctx, &n, dialect.From(table).Select(goqu.COUNT("*"))))
		assert.Zero(t, n, table)
	}
}

func addArtifact(t *testing.T, store *Store, at domain.Timestamp, runID string) {
	t.Helper()
	ctx := t.Context()
	require.NoError(t, store.SaveTask(ctx, domain.RunTask{
		ID: "task", RunID: runID, Slot: 1, CreatedAt: at, RulesSource: "none", CollectionStatus: domain.CollectionNotStarted,
	}))
	require.NoError(t, store.exec(ctx, dialect.Insert("run_artifacts").Rows(goqu.Record{
		"artifact_id": "artifact", "run_id": runID, "task_id": "task", "observed_at_utc": at,
		"stream": "stdout", "dedup_key": "one", "fields_json": "{}", "sanitized_source": "safe",
	}).Prepared(true)))
	require.NoError(t, store.exec(ctx, dialect.Insert("run_artifact_fields").Rows(goqu.Record{
		"artifact_id": "artifact", "run_id": runID, "field_name": "result",
		"field_type": "string", "field_value_text": "complete",
	}).Prepared(true)))
}

func testJob(t *testing.T, store *Store, now time.Time) domain.Job {
	t.Helper()
	at := domain.At(now)
	job := domain.Job{
		ID: "job", ClusterID: "origin", ServiceName: "scheduled", ServiceExists: true, Active: true,
		EffectiveTZ: "UTC", CreatedAt: at, LastSeenAt: at, UpdatedAt: at,
	}
	require.NoError(t, store.InsertJob(t.Context(), job))
	return job
}

func testRun(job domain.Job, id string, at domain.Timestamp) domain.Run {
	return domain.Run{
		ID: id, JobID: job.ID, ServiceID: "service", EffectiveTZ: "UTC", TriggerSource: domain.Manual,
		Stage: domain.Finished, Status: domain.Succeeded, CollectionStatus: domain.CollectionNotStarted,
		CreatedAt: at, UpdatedAt: at,
	}
}

func TestHistoryUsesScheduledEventTimeAfterDowntime(t *testing.T) {
	store := newTestStore(t)
	ctx := t.Context()
	recorded := domain.At(time.Date(2026, 5, 3, 2, 0, 0, 0, time.UTC))
	job := testJob(t, store, recorded.Time)

	for _, day := range []struct {
		id  string
		day int
	}{
		{"day-1", 1}, {"day-2", 2}, {"day-3", 3},
	} {
		at := domain.At(time.Date(2026, 5, day.day, 1, 0, 0, 0, time.UTC))
		run := testRun(job, day.id, recorded)
		run.TriggerSource, run.Status = domain.Scheduler, domain.Missed
		run.ScheduledAt = &at
		require.NoError(t, store.InsertRun(ctx, run))
	}

	from := domain.At(time.Date(2026, 5, 1, 0, 0, 0, 0, time.UTC))
	to := domain.At(time.Date(2026, 5, 3, 0, 0, 0, 0, time.UTC))
	window, err := store.History(ctx, HistoryFilter{JobID: job.ID, From: &from, To: &to}, nil, nil, 10)
	require.NoError(t, err)
	require.Len(t, window, 2)
	assert.Equal(t, []string{"day-2", "day-1"}, []string{window[0].ID, window[1].ID})

	latest, err := store.LatestRun(ctx, job.ID, false)
	require.NoError(t, err)
	assert.Equal(t, "day-3", latest.ID)
}
