package storage

import (
	"path/filepath"
	"testing"
	"time"

	"github.com/doug-martin/goqu/v9"
	"github.com/pressly/goose/v3"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/swarm-deploy/cron-controller/internal/domain"
	migrations "github.com/swarm-deploy/cron-controller/migrations/sqlite"
)

func TestCollectionRollup(t *testing.T) {
	for _, tc := range []struct {
		name  string
		tasks []domain.CollectionStatus
		want  domain.CollectionStatus
	}{
		{"all rejected before starting", []domain.CollectionStatus{domain.CollectionNotStarted, domain.CollectionNotStarted}, domain.CollectionNotStarted},
		{"exclude pre-container rejection", []domain.CollectionStatus{domain.CollectionNotStarted, domain.CollectionDisabled}, domain.CollectionDisabled},
		{"pending outranks all terminal outcomes", []domain.CollectionStatus{domain.CollectionPartial, domain.CollectionPending}, domain.CollectionPending},
		{"partial outranks invalid mapping", []domain.CollectionStatus{domain.CollectionPartial, domain.CollectionInvalid}, domain.CollectionPartial},
		{"mixed success and unavailable", []domain.CollectionStatus{domain.CollectionCollected, domain.CollectionUnavailable}, domain.CollectionPartial},
		{"invalid mapping", []domain.CollectionStatus{domain.CollectionDisabled, domain.CollectionInvalid}, domain.CollectionInvalid},
		{"unavailable", []domain.CollectionStatus{domain.CollectionNotStarted, domain.CollectionUnavailable}, domain.CollectionUnavailable},
		{"collected and disabled", []domain.CollectionStatus{domain.CollectionCollected, domain.CollectionDisabled}, domain.CollectionCollected},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var tasks []domain.RunTask
			for _, status := range tc.tasks {
				reason := string(status)
				tasks = append(tasks, domain.RunTask{CollectionStatus: status, CollectionReason: &reason})
			}
			got, _ := rollup(tasks)
			assert.Equal(t, tc.want, got)
		})
	}
}

func TestMigrateStageOneHistory(t *testing.T) {
	ctx := t.Context()
	path := filepath.Join(t.TempDir(), "stage-one.db")
	pool, err := openPool(ctx, path, true, 1)
	require.NoError(t, err)
	provider, err := goose.NewProvider(goose.DialectSQLite3, pool.DB, migrations.FS,
		goose.WithDisableGlobalRegistry(true), goose.WithLogger(goose.NopLogger()))
	require.NoError(t, err)
	_, err = provider.UpTo(ctx, 1)
	require.NoError(t, err)
	at := domain.At(time.Now())
	insert := func(table string, values goqu.Record) {
		t.Helper()
		stmt, args, err := dialect.Insert(table).Rows(values).Prepared(true).ToSQL()
		require.NoError(t, err)
		_, err = pool.ExecContext(ctx, stmt, args...)
		require.NoError(t, err)
	}
	insert(jobsTable, goqu.Record{"job_id": "job", "cluster_id": "cluster", "service_name": "job",
		"created_at_utc": at, "updated_at_utc": at, "last_seen_at_utc": at})
	for _, run := range []string{"with-task", "without-task"} {
		insert(runsTable, goqu.Record{"run_id": run, "job_id": "job", "service_id": "service",
			"created_at_utc": at, "updated_at_utc": at, "finished_at_utc": at,
			"status": domain.Unknown, "stage": domain.Finished, "trigger_source": domain.Manual})
	}
	insert(tasksTable, goqu.Record{"task_id": "legacy", "run_id": "with-task", "slot": 1,
		"created_at_utc": at, "finished_at_utc": at})
	require.NoError(t, pool.Close())
	store, err := Open(ctx, path)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, store.Close()) })
	run, err := store.Run(ctx, "without-task")
	require.NoError(t, err)
	assert.True(t, run.EverUnknown)
	assert.Equal(t, domain.Unknown, run.Status)
	assert.Equal(t, domain.CollectionUnavailable, run.CollectionStatus)
	task, err := store.Task(ctx, "with-task", "legacy")
	require.NoError(t, err)
	assert.Nil(t, task.TTY)
	assert.Equal(t, domain.CollectionPending, task.CollectionStatus)
}
