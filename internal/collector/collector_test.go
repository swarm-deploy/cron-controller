package collector

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"log/slog"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/containerd/errdefs"
	"github.com/docker/docker/api/types/container"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"github.com/swarm-deploy/cron-controller/internal/artifacts"
	"github.com/swarm-deploy/cron-controller/internal/docker/mockdocker"
	"github.com/swarm-deploy/cron-controller/internal/domain"
	"github.com/swarm-deploy/cron-controller/internal/registry"
	"github.com/swarm-deploy/cron-controller/internal/storage"
)

type fixture struct {
	t         *testing.T
	store     *storage.Store
	path      string
	now       time.Time
	docker    *mockdocker.MockClient
	collector *Collector
}

func newFixture(t *testing.T) *fixture {
	t.Helper()
	f := &fixture{t: t, path: filepath.Join(t.TempDir(), "collector.db"),
		now: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC), docker: mockdocker.NewMockClient(gomock.NewController(t))}
	f.open()
	t.Cleanup(func() { require.NoError(t, f.store.Close()) })
	at := domain.At(f.now)
	require.NoError(t, f.store.InsertJob(t.Context(), domain.Job{
		ID: "job", ClusterID: "test", ServiceName: "backup", CreatedAt: at, UpdatedAt: at, LastSeenAt: at,
	}))
	require.NoError(t, f.store.InsertRun(t.Context(), domain.Run{
		ID: "run", JobID: "job", ServiceID: "service", Stage: domain.Finished, Status: domain.Succeeded,
		CollectionStatus: domain.CollectionPending, CreatedAt: at, UpdatedAt: at, FinishedAt: &at,
	}))
	return f
}

func (f *fixture) open() {
	f.t.Helper()
	var err error
	f.store, err = storage.Open(f.t.Context(), f.path)
	require.NoError(f.t, err)
	f.collector = New(f.store, f.docker, registry.New(nil), slog.New(slog.NewTextHandler(io.Discard, nil)),
		func() time.Time { return f.now })
}

func (f *fixture) putTask(id string, status domain.CollectionStatus, tty bool) {
	f.t.Helper()
	_, rules, _ := artifacts.Select(map[string]string{artifacts.MappingLabel: "{db: name}"}, nil, false)
	at := domain.At(f.now)
	task := domain.RunTask{
		ID: id, RunID: "run", Image: "postgres-backup:1.0", TTY: &tty, CollectionStatus: status,
		CreatedAt: at, FinishedAt: &at, RulesSource: artifacts.Service,
	}
	if status == domain.CollectionPending {
		task.RulesJSON = new(rules.Snapshot())
	}
	require.NoError(f.t, f.store.SaveTask(f.t.Context(), task))
}

func (f *fixture) claim() (domain.RunTask, error) {
	return f.store.ClaimCollection(f.t.Context(), f.now, attemptTimeout+writeTimeout, cycleTimeout, maxAttempts)
}

func (f *fixture) attempt() domain.RunTask {
	f.t.Helper()
	task, err := f.claim()
	require.NoError(f.t, err)
	f.collector.attempt(f.t.Context(), task)
	saved, err := f.store.Task(f.t.Context(), task.RunID, task.ID)
	require.NoError(f.t, err)
	return saved
}

func TestRetryTimingAndDeadlinePersistAcrossRestart(t *testing.T) {
	f := newFixture(t)
	f.putTask("task", domain.CollectionPending, true)
	started := f.now
	f.docker.EXPECT().TaskLogs(gomock.Any(), "task", logOptions("all")).Return(nil, errdefs.ErrUnavailable).Times(3)
	first := f.attempt()
	require.Equal(t, domain.CollectionPending, first.CollectionStatus)
	assert.Equal(t, 1, first.CollectionAttempts)
	assert.Equal(t, started.Add(2*time.Second), first.NextAttemptAt.Time)
	assert.Equal(t, started.Add(75*time.Second), first.CollectionDeadline.Time)
	require.NoError(t, f.store.Close())
	f.open()
	_, err := f.claim()
	assert.ErrorIs(t, err, storage.ErrNotFound)
	f.now = first.NextAttemptAt.Time
	second := f.attempt()
	require.Equal(t, domain.CollectionPending, second.CollectionStatus)
	assert.Equal(t, 2, second.CollectionAttempts)
	assert.Equal(t, f.now.Add(8*time.Second), second.NextAttemptAt.Time)
	assert.Equal(t, first.CollectionDeadline, second.CollectionDeadline)
	f.now = second.NextAttemptAt.Time
	third := f.attempt()
	assert.Equal(t, 3, third.CollectionAttempts)
	assert.Equal(t, domain.CollectionUnavailable, third.CollectionStatus)
	assert.Nil(t, third.NextAttemptAt)
	assert.Equal(t, first.CollectionDeadline, third.CollectionDeadline)
	f.now = first.CollectionDeadline.Time
	_, err = f.claim()
	assert.ErrorIs(t, err, storage.ErrNotFound)
}

func TestBudgetExpiryCommitsWithoutAnotherPendingTask(t *testing.T) {
	f := newFixture(t)
	f.putTask("task", domain.CollectionPending, true)
	claimed, err := f.claim()
	require.NoError(t, err)
	require.NoError(t, f.store.Close())
	f.open()
	f.now = claimed.CollectionDeadline.Time
	_, err = f.claim()
	require.ErrorIs(t, err, storage.ErrNotFound)
	task, err := f.store.Task(t.Context(), "run", "task")
	require.NoError(t, err)
	assert.Equal(t, domain.CollectionUnavailable, task.CollectionStatus)
	assert.Equal(t, "collection_budget_exhausted", *task.CollectionReason)
	assert.Equal(t, claimed.CollectionDeadline, task.CollectionDeadline)
	run, err := f.store.Run(t.Context(), "run")
	require.NoError(t, err)
	assert.Equal(t, domain.Succeeded, run.Status)
	assert.Equal(t, domain.CollectionUnavailable, run.CollectionStatus)
}

func TestRetryDedupAndPerRunQuota(t *testing.T) {
	f := newFixture(t)
	f.putTask("one", domain.CollectionPending, false)
	f.putTask("two", domain.CollectionPending, false)
	repeated := "2026-01-01T00:00:00Z db=same omitted=private\n"
	raw := strings.Repeat(repeated, maxArtifacts)
	f.docker.EXPECT().TaskLogs(gomock.Any(), "one", logOptions("all")).
		Return(io.NopCloser(bytes.NewReader(append(frame(1, raw), frame(3, "worker unavailable")...))), nil)
	start := f.attempt()
	require.Equal(t, domain.CollectionPending, start.CollectionStatus)
	rows, err := f.store.Artifacts(t.Context(), "run", nil, nil, maxArtifacts+1)
	require.NoError(t, err)
	require.Len(t, rows, maxArtifacts)
	assert.NotContains(t, rows[0].SanitizedSource, "omitted")
	f.docker.EXPECT().TaskLogs(gomock.Any(), "two", logOptions("all")).
		Return(io.NopCloser(bytes.NewReader(frame(2, repeated))), nil)
	secondTask := f.attempt()
	assert.Equal(t, domain.CollectionPartial, secondTask.CollectionStatus)
	assert.Equal(t, "artifact_limit", *secondTask.CollectionReason)
	f.now = start.NextAttemptAt.Time
	f.docker.EXPECT().TaskLogs(gomock.Any(), "one", logOptions("all")).
		Return(io.NopCloser(bytes.NewReader(frame(1, raw))), nil)
	retried := f.attempt()
	assert.Equal(t, domain.CollectionCollected, retried.CollectionStatus, "duplicates do not use quota")
	assert.Nil(t, retried.CollectionReason)
	again, err := f.store.Artifacts(t.Context(), "run", &storage.FieldFilter{Name: "name", Type: "string", Value: "same"}, nil, maxArtifacts+1)
	require.NoError(t, err)
	assert.Equal(t, rows, again)
	run, err := f.store.Run(t.Context(), "run")
	require.NoError(t, err)
	assert.Equal(t, domain.CollectionPartial, run.CollectionStatus)
	assert.Equal(t, domain.Succeeded, run.Status)
}

func TestCollectorUsesExactlyFourConcurrentWorkers(t *testing.T) {
	f := newFixture(t)
	const total = 6
	for i := range total {
		f.putTask(fmt.Sprintf("task-%02d", i), domain.CollectionPending, true)
	}
	started := make(chan string, total)
	gates := make(chan struct{})
	ctx, cancel := context.WithCancel(t.Context())
	t.Cleanup(cancel)
	f.docker.EXPECT().TaskLogs(gomock.Any(), gomock.Any(), logOptions("all")).Times(total).
		DoAndReturn(func(ctx context.Context, id string, _ container.LogsOptions) (io.ReadCloser, error) {
			started <- id
			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-gates:
				return io.NopCloser(strings.NewReader("db=example\n")), nil
			}
		})
	done := make(chan error, 1)
	go func() { done <- f.collector.Serve(ctx) }()
	t.Cleanup(func() {
		cancel()
		select {
		case err := <-done:
			assert.NoError(t, err)
		case <-time.After(5 * time.Second):
			t.Error("collectors did not stop")
		}
	})
	for range workers {
		select {
		case <-started:
		case <-time.After(5 * time.Second):
			t.Fatal("worker did not start")
		}
	}
	select {
	case <-started:
		t.Fatal("more than four concurrent workers")
	case <-time.After(60 * time.Millisecond):
	}
	close(gates)
	require.Eventually(t, func() bool {
		rows, err := f.store.Artifacts(t.Context(), "run", nil, nil, total+1)
		return err == nil && len(rows) == total
	}, 5*time.Second, 10*time.Millisecond)
}

func TestCollectorSkipsTerminalRuleDecisions(t *testing.T) {
	f := newFixture(t)
	f.putTask("disabled", domain.CollectionDisabled, true)
	f.putTask("invalid", domain.CollectionInvalid, true)
	f.putTask("rejected", domain.CollectionNotStarted, true)
	_, err := f.claim()
	assert.ErrorIs(t, err, storage.ErrNotFound)
	snapshot := domain.At(f.now)
	require.NoError(t, f.store.SaveTask(t.Context(), domain.RunTask{
		ID: "missing-digest", RunID: "run", Image: "postgres-backup:1.0", RulesSource: artifacts.Unknown,
		CollectionStatus: domain.CollectionPending, CreatedAt: snapshot, FinishedAt: &snapshot,
	}))
	result := f.attempt()
	assert.Equal(t, domain.CollectionUnavailable, result.CollectionStatus)
	assert.Equal(t, "image_digest_missing", *result.CollectionReason)
}

func TestProjectionLimitsAndSensitiveDiagnostics(t *testing.T) {
	f := newFixture(t)
	f.putTask("task", domain.CollectionPending, true)
	task, err := f.store.Task(t.Context(), "run", "task")
	require.NoError(t, err)
	for _, tc := range []struct {
		name, mapping, data, diagnostic string
		status                          domain.CollectionStatus
	}{
		{"oversized projection", "{value: result}", "value=" + strings.Repeat("x", maxProjection+1), "artifact_projection_limit", domain.CollectionPartial},
		{"recognizable secret", "{value: result}", "value=https://object.test/path?X-Amz-Signature=hidden", "sensitive_projection", domain.CollectionCollected},
		{"too many fields",
			"{a: a, b: b, c: c, d: d, e: e, f: f, g: g, h: h, i: i, j: j, k: k, l: l, m: m, n: n, o: o, p: p, q: q}",
			"a=1 b=1 c=1 d=1 e=1 f=1 g=1 h=1 i=1 j=1 k=1 l=1 m=1 n=1 o=1 p=1 q=1",
			"artifact_field_limit", domain.CollectionPartial},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, rules, state := artifacts.Select(map[string]string{artifacts.MappingLabel: tc.mapping}, nil, false)
			require.Equal(t, domain.CollectionPending, state)
			p := newProjector(f.store, task, rules)
			require.NoError(t, p.project(t.Context(), streamLine{text: []byte(tc.data)}))
			got := p.finish(t.Context(), nil, false)
			assert.Equal(t, tc.status, got.status)
			assert.Equal(t, tc.diagnostic, got.reason)
		})
	}
	rows, err := f.store.Artifacts(t.Context(), task.RunID, nil, nil, 1)
	require.NoError(t, err)
	assert.Empty(t, rows)
}

func TestRetryDedupIgnoresDisappearingUnrelatedLinesAndKeepsDuplicates(t *testing.T) {
	f := newFixture(t)
	f.putTask("dedup-task", domain.CollectionPending, false)

	firstStream := append(
		frame(1, "2026-01-01T00:00:00Z msg=irrelevant\n2026-01-01T00:00:00Z db=users\n"),
		frame(3, "worker error")...,
	)
	f.docker.EXPECT().TaskLogs(gomock.Any(), "dedup-task", logOptions("all")).
		Return(io.NopCloser(bytes.NewReader(firstStream)), nil)
	first := f.attempt()
	require.Equal(t, domain.CollectionPending, first.CollectionStatus)

	f.now = first.NextAttemptAt.Time
	secondStream := frame(1, "2026-01-01T00:00:00Z db=users\n2026-01-01T00:00:00Z db=users\n")
	f.docker.EXPECT().TaskLogs(gomock.Any(), "dedup-task", logOptions("all")).
		Return(io.NopCloser(bytes.NewReader(secondStream)), nil)
	second := f.attempt()
	require.Equal(t, domain.CollectionCollected, second.CollectionStatus)

	// First occurrence must not be duplicated, while identical second occurrence is kept separately (total 2).
	rows, err := f.store.Artifacts(t.Context(), "run", nil, nil, 10)
	require.NoError(t, err)
	assert.Len(t, rows, 2)
}
