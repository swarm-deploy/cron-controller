package grpcserver

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"io"
	"log/slog"
	"net"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/docker/docker/api/types/container"
	"github.com/docker/docker/api/types/swarm"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/swarm-deploy/cron-controller/internal/artifacts"
	"github.com/swarm-deploy/cron-controller/internal/collector"
	"github.com/swarm-deploy/cron-controller/internal/config"
	"github.com/swarm-deploy/cron-controller/internal/docker/mockdocker"
	"github.com/swarm-deploy/cron-controller/internal/domain"
	"github.com/swarm-deploy/cron-controller/internal/engine"
	"github.com/swarm-deploy/cron-controller/internal/registry"
	"github.com/swarm-deploy/cron-controller/internal/storage"
	"github.com/swarm-deploy/cron-controller/internal/testutil"
	"github.com/swarm-deploy/cron-controller/internal/validator"
	pb "github.com/swarm-deploy/cron-controller/pkg/grpc-api/croncontroller/v1"
)

type fixture struct {
	t       *testing.T
	store   *storage.Store
	docker  *mockdocker.MockClient
	engine  *engine.Engine
	api     *Server
	now     time.Time
	job     domain.Job
	service swarm.Service
}

func newFixture(t *testing.T) *fixture {
	t.Helper()
	ctx := t.Context()
	store, err := storage.Open(ctx, filepath.Join(t.TempDir(), "rpc.db"))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, store.Close()) })
	f := &fixture{
		t: t, store: store, docker: mockdocker.NewMockClient(gomock.NewController(t)),
		now: time.Date(2026, 5, 1, 0, 0, 0, 0, time.UTC),
		service: swarm.Service{
			ID: "service", Meta: swarm.Meta{Version: swarm.Version{Index: 5}},
			Spec: swarm.ServiceSpec{
				Annotations: swarm.Annotations{Name: "warehouse", Labels: map[string]string{
					validator.ScheduleLabel: "* * * * *", "com.docker.stack.namespace": "backup",
					artifacts.MappingLabel: "{db: database}", artifacts.MatchLabel: "{kind: private-label-value}",
				}},
				Mode: swarm.ServiceMode{Replicated: &swarm.ReplicatedService{Replicas: new(uint64(0))}},
				TaskTemplate: swarm.TaskSpec{
					ContainerSpec: &swarm.ContainerSpec{Image: "busybox:1", Env: []string{"TOKEN=secret-value"}},
					RestartPolicy: &swarm.RestartPolicy{Condition: swarm.RestartPolicyConditionNone},
				},
			},
		},
	}
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	now := func() time.Time { return f.now }
	f.engine = engine.New(store, f.docker, engine.Options{Timezone: "UTC", Now: now, Logger: logger, RetentionDays: 90})
	worker := collector.New(store, f.docker, registry.New(nil), logger, now)
	f.api = New(store, f.engine, worker)
	f.docker.EXPECT().SwarmClusterID(gomock.Any()).Return("cluster", nil)
	f.docker.EXPECT().ListServices(gomock.Any()).Return([]swarm.Service{f.service}, nil)
	require.NoError(t, f.engine.Start(ctx))
	jobs, err := store.Jobs(ctx)
	require.NoError(t, err)
	require.Len(t, jobs, 1)
	f.job = jobs[0]
	return f
}

func (f *fixture) seedRun(id string, at time.Time, state domain.Status, collection domain.CollectionStatus, parent *string) {
	f.t.Helper()
	recorded := domain.At(at)
	require.NoError(f.t, f.store.InsertRun(f.t.Context(), domain.Run{
		ID: id, JobID: f.job.ID, ServiceID: f.service.ID, Stage: domain.Finished, Status: state,
		CollectionStatus: collection, CreatedAt: recorded, UpdatedAt: recorded, FinishedAt: &recorded,
		RerunOf: parent, TriggerSource: domain.Manual,
	}))
}

func (f *fixture) seedArtifact(runID, id string, val artifacts.Value) {
	f.t.Helper()
	at := domain.At(f.now)
	taskID := runID + "-task"
	_, rules, _ := artifacts.Select(map[string]string{artifacts.MappingLabel: "{key: value}"}, nil, false)
	require.NoError(f.t, f.store.SaveTask(f.t.Context(), domain.RunTask{
		ID: taskID, RunID: runID, CreatedAt: at, FinishedAt: &at, TTY: new(true),
		CollectionStatus: domain.CollectionCollected, RulesSource: artifacts.Service, RulesJSON: new(rules.Snapshot()),
	}))
	source := `{"value":{"type":"` + string(val.Type) + `","text":"` + val.Text + `"}}`
	full, err := f.store.SaveProjections(f.t.Context(), runID, []domain.Projection{{
		Artifact: domain.Artifact{ID: id, RunID: runID, TaskID: taskID, ObservedAt: at, Stream: "tty",
			DedupKey: id, FieldsJSON: source, SanitizedSource: source},
		Fields: []domain.ArtifactField{{ArtifactID: id, RunID: runID, Name: "value", Type: string(val.Type), Value: val.Text}},
	}}, 1000)
	require.NoError(f.t, err)
	require.False(f.t, full)
}

func (f *fixture) expectObservation(svc swarm.Service) {
	f.t.Helper()
	gomock.InOrder(
		f.docker.EXPECT().InspectService(gomock.Any(), svc.ID).Return(svc, nil),
		f.docker.EXPECT().ListTasks(gomock.Any(), svc.ID).Return(nil, nil),
		f.docker.EXPECT().InspectService(gomock.Any(), svc.ID).Return(svc, nil),
	)
}

func (f *fixture) listener() (*bufconn.Listener, *testutil.CA) {
	f.t.Helper()
	ca := testutil.NewCA(f.t)
	_, cert, key := ca.Issue(f.t, []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}, "server.test")
	server, err := f.api.Listener(config.TLS{CertFile: cert, KeyFile: key, ClientCAFile: ca.File, ClientDNSName: "controller.test"})
	require.NoError(f.t, err)
	listener := bufconn.Listen(1 << 20)
	done := make(chan error, 1)
	go func() { done <- server.Serve(listener) }()
	f.t.Cleanup(func() {
		server.Stop()
		_ = listener.Close()
		assert.NoError(f.t, <-done)
	})
	return listener, ca
}

func dial(t *testing.T, listener *bufconn.Listener, creds credentials.TransportCredentials) pb.CronControllerServiceClient {
	t.Helper()
	conn, err := grpc.NewClient("passthrough:///server.test", grpc.WithTransportCredentials(creds),
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return listener.DialContext(ctx) }))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, conn.Close()) })
	return pb.NewCronControllerServiceClient(conn)
}

func (f *fixture) client() pb.CronControllerServiceClient {
	f.t.Helper()
	listener, ca := f.listener()
	cert, _, _ := ca.Issue(f.t, []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}, "controller.test")
	return dial(f.t, listener, credentials.NewTLS(&tls.Config{
		MinVersion: tls.VersionTLS13, RootCAs: ca.Pool, ServerName: "server.test", Certificates: []tls.Certificate{cert},
	}))
}

func TestPlaintextGRPCWorksWhenTLSOmitted(t *testing.T) {
	f := newFixture(t)
	server, err := f.api.Listener(config.TLS{})
	require.NoError(t, err)
	listener := bufconn.Listen(1 << 20)
	done := make(chan error, 1)
	go func() { done <- server.Serve(listener) }()
	t.Cleanup(func() {
		server.Stop()
		_ = listener.Close()
		assert.NoError(t, <-done)
	})
	client := dial(t, listener, insecure.NewCredentials())
	jobs, err := client.ListJobs(t.Context(), &pb.ListJobsRequest{})
	require.NoError(t, err)
	assert.Len(t, jobs.GetJobs(), 1)
}

func TestMutualTLSRequiresExactDNSAndUsage(t *testing.T) {
	f := newFixture(t)
	listener, ca := f.listener()
	other := testutil.NewCA(t)
	for _, tc := range []struct {
		name, san string
		issuer    *testutil.CA
		usage     []x509.ExtKeyUsage
		plaintext bool
		want      codes.Code
	}{
		{"valid client", "controller.test", ca, []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}, false, codes.OK},
		{"missing cert", "", nil, nil, false, codes.Unavailable},
		{"wrong DNS", "other.test", ca, []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}, false, codes.Unavailable},
		{"wildcard SAN", "*.test", ca, []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}, false, codes.Unavailable},
		{"any usage is not client usage", "controller.test", ca, []x509.ExtKeyUsage{x509.ExtKeyUsageAny}, false, codes.Unavailable},
		{"foreign CA", "controller.test", other, []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}, false, codes.Unavailable},
		{"plaintext", "", nil, nil, true, codes.Unavailable},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var creds credentials.TransportCredentials = insecure.NewCredentials()
			if !tc.plaintext {
				clientTLS := &tls.Config{MinVersion: tls.VersionTLS13, RootCAs: ca.Pool, ServerName: "server.test"}
				if tc.issuer != nil {
					cert, _, _ := tc.issuer.Issue(t, tc.usage, tc.san)
					clientTLS.Certificates = []tls.Certificate{cert}
				}
				creds = credentials.NewTLS(clientTLS)
			}
			client := dial(t, listener, creds)
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			_, err := client.ListJobs(ctx, &pb.ListJobsRequest{})
			assert.Equal(t, tc.want, status.Code(err))
		})
	}
}

func TestReadRPCsAndTypedPaginatedHistory(t *testing.T) {
	f := newFixture(t)
	client := f.client()
	ctx := t.Context()
	f.seedRun("number", f.now, domain.Succeeded, domain.CollectionCollected, nil)
	f.seedRun("string", f.now, domain.Succeeded, domain.CollectionCollected, new("number"))
	f.seedRun("pending", f.now.Add(-time.Hour), domain.Unknown, domain.CollectionPending, nil)
	f.seedArtifact("number", "a", artifacts.Value{Type: artifacts.Number, Text: "10"})
	f.seedArtifact("number", "c", artifacts.Value{Type: artifacts.Number, Text: "10"})
	f.seedArtifact("number", "b", artifacts.Value{Type: artifacts.String, Text: "10"})
	f.seedArtifact("string", "d", artifacts.Value{Type: artifacts.String, Text: "10"})
	from, to := domain.At(f.now.Add(-2*time.Hour)), domain.At(f.now.Add(-time.Hour))
	require.NoError(t, f.store.InsertAudit(ctx, domain.AuditEvent{
		ID: "gap", JobID: &f.job.ID, Type: "schedule_gap", Source: domain.Scheduler,
		GapFrom: &from, GapTo: &to, GapCount: new(60), CreatedAt: domain.At(f.now),
	}))
	jobs, err := client.ListJobs(ctx, &pb.ListJobsRequest{})
	require.NoError(t, err)
	require.Len(t, jobs.GetJobs(), 1)
	job := jobs.GetJobs()[0]
	assert.Len(t, job.GetNextDueTimes(), 3)
	assert.Equal(t, "backup", job.GetStackName())
	assert.Equal(t, uint64(5), job.GetObservedVersion())
	assert.Equal(t, "string", job.GetLastSuccessRun().GetRunId())
	assert.Equal(t, f.now, jobs.GetLastReconcileAt().AsTime())

	number := &pb.ListRunsRequest{StackName: "backup", FieldName: new("value"), FieldType: "number", FieldValue: new("10.00")}
	results, err := client.ListRuns(ctx, number)
	require.NoError(t, err)
	require.Len(t, results.GetRuns(), 1)
	assert.Equal(t, "number", results.GetRuns()[0].GetRunId())
	stringsPage, err := client.ListRuns(ctx, &pb.ListRunsRequest{
		JobId: f.job.ID, FieldName: new("value"), FieldValue: new("10"), PageSize: 1,
	})
	require.NoError(t, err)
	require.Len(t, stringsPage.GetRuns(), 1)
	assert.Equal(t, "string", stringsPage.GetRuns()[0].GetRunId())
	require.NotEmpty(t, stringsPage.GetNextCursor())
	next, err := client.ListRuns(ctx, &pb.ListRunsRequest{
		JobId: f.job.ID, FieldName: new("value"), FieldValue: new("10"), PageSize: 1, Cursor: stringsPage.GetNextCursor(),
	})
	require.NoError(t, err)
	require.Len(t, next.GetRuns(), 1)
	assert.Equal(t, "number", next.GetRuns()[0].GetRunId())
	number.Cursor = stringsPage.GetNextCursor()
	_, err = client.ListRuns(ctx, number)
	assert.Equal(t, codes.InvalidArgument, status.Code(err))

	empty, err := client.ListRuns(ctx, &pb.ListRunsRequest{
		ServiceName: "warehouse", From: timestamppb.New(from.Time), To: timestamppb.New(f.now),
		FieldName: new("value"), FieldType: "number", FieldValue: new("123"),
	})
	require.NoError(t, err)
	assert.Empty(t, empty.GetRuns())
	require.Len(t, empty.GetScheduleGaps(), 1)
	assert.Equal(t, int64(60), empty.GetScheduleGaps()[0].GetCount())
	assert.Equal(t, int64(1), empty.GetCoverage().GetIncompleteObservations())
	assert.Equal(t, int64(1), empty.GetCoverage().GetPendingCollections())
	assert.Equal(t, to.Time, empty.GetCoverage().GetLastIncompleteAt().AsTime())

	run, err := client.GetRun(ctx, &pb.GetRunRequest{RunId: "number"})
	require.NoError(t, err)
	require.Len(t, run.GetTasks(), 1)
	assert.Equal(t, []string{"value"}, run.GetTasks()[0].GetRules().GetOutputFields())
	require.Len(t, run.GetReruns(), 1)
	assert.Equal(t, "string", run.GetReruns()[0].GetRunId())
	assert.Len(t, run.GetArtifacts(), 3)
	rerun, err := client.GetRun(ctx, &pb.GetRunRequest{RunId: "string"})
	require.NoError(t, err)
	assert.Equal(t, "number", rerun.GetOriginalRun().GetRunId())

	page, err := client.ListRunArtifacts(ctx, &pb.ListRunArtifactsRequest{
		RunId: "number", FieldName: new("value"), FieldType: "number", FieldValue: new("10"), PageSize: 1,
	})
	require.NoError(t, err)
	require.Len(t, page.GetArtifacts(), 1)
	assert.Equal(t, "a", page.GetArtifacts()[0].GetArtifactId())
	assert.Equal(t, []string{"value"}, page.GetOutputFields())
	require.NotEmpty(t, page.GetNextCursor())
	final, err := client.ListRunArtifacts(ctx, &pb.ListRunArtifactsRequest{
		RunId: "number", FieldName: new("value"), FieldType: "number", FieldValue: new("10.0"), Cursor: page.GetNextCursor(),
	})
	require.NoError(t, err)
	require.Len(t, final.GetArtifacts(), 1)
	assert.Equal(t, "c", final.GetArtifacts()[0].GetArtifactId())
	_, err = client.ListRunArtifacts(ctx, &pb.ListRunArtifactsRequest{
		RunId: "number", FieldName: new("value"), FieldValue: new("10"), Cursor: page.GetNextCursor(),
	})
	assert.Equal(t, codes.InvalidArgument, status.Code(err))
}

func TestRPCFilterValidation(t *testing.T) {
	f := newFixture(t)
	client := f.client()
	for _, req := range []*pb.ListRunsRequest{
		{FieldName: new("key")},
		{FieldValue: new("value")},
		{FieldName: new(""), FieldValue: new("value")},
		{FieldName: new("key"), FieldType: "number", FieldValue: new("1e128")},
		{FieldName: new("key"), FieldType: "boolean", FieldValue: new("True")},
		{FieldName: new("key"), FieldType: "object", FieldValue: new("{}")},
		{From: &timestamppb.Timestamp{Nanos: -1}},
		{From: timestamppb.New(f.now.Add(time.Second)), To: timestamppb.New(f.now)},
		{PageSize: 101},
		{Cursor: "invalid"},
	} {
		_, err := client.ListRuns(t.Context(), req)
		assert.Equal(t, codes.InvalidArgument, status.Code(err), "%v", req)
	}
}

func TestGetTaskLogsOwnershipCapsAndAvailability(t *testing.T) {
	f := newFixture(t)
	client := f.client()
	f.seedRun("run", f.now, domain.Succeeded, domain.CollectionCollected, nil)
	f.seedArtifact("run", "a", artifacts.Value{Type: artifacts.Number, Text: "10"})
	_, err := client.GetTaskLogs(t.Context(), &pb.GetTaskLogsRequest{RunId: "some-other-run", TaskId: "run-task"})
	assert.Equal(t, codes.NotFound, status.Code(err))
	req := &pb.GetTaskLogsRequest{RunId: "run", TaskId: "run-task", Tail: 10_000}
	expect := container.LogsOptions{ShowStdout: true, ShowStderr: true, Timestamps: true, Tail: "200"}
	f.docker.EXPECT().TaskLogs(gomock.Any(), "run-task", expect).Return(io.NopCloser(strings.NewReader(
		"2026-05-01T00:00:00Z first\x1bline\n"+
			"Authorization: Bearer private-token\n"+strings.Repeat("plain\n", 200))), nil)
	lines, err := client.GetTaskLogs(t.Context(), req)
	require.NoError(t, err)
	assert.Equal(t, "available", lines.GetAvailability())
	assert.True(t, lines.GetTruncated())
	require.Len(t, lines.GetLines(), 200)
	assert.Equal(t, "first\\x1bline", lines.GetLines()[0].GetText())
	assert.Equal(t, "[redacted]", lines.GetLines()[1].GetText())

	f.docker.EXPECT().TaskLogs(gomock.Any(), "run-task", expect).Return(io.NopCloser(strings.NewReader(
		strings.Repeat(strings.Repeat("a", 16<<10)+"\n", 32))), nil)
	lines, err = client.GetTaskLogs(t.Context(), req)
	require.NoError(t, err)
	assert.True(t, lines.GetTruncated())
	assert.Equal(t, "raw_byte_limit", lines.GetReason())
	count := 0
	for _, line := range lines.GetLines() {
		count += len(line.GetText())
	}
	assert.LessOrEqual(t, count, 256<<10)
	f.docker.EXPECT().TaskLogs(gomock.Any(), "run-task", expect).Return(io.NopCloser(strings.NewReader("")), nil)
	lines, err = client.GetTaskLogs(t.Context(), req)
	require.NoError(t, err)
	assert.Equal(t, "unavailable", lines.GetAvailability())
	saved, err := f.store.Task(t.Context(), "run", "run-task")
	require.NoError(t, err)
	assert.Equal(t, domain.CollectionCollected, saved.CollectionStatus)
	assert.Zero(t, saved.CollectionAttempts)
}

func TestStartRunAcceptsWebSourceWithoutActor(t *testing.T) {
	for _, tc := range []struct {
		source  domain.Source
		rerunOf string
	}{
		{source: domain.Manual},
		{source: domain.Rerun, rerunOf: "original"},
	} {
		t.Run(string(tc.source), func(t *testing.T) {
			f := newFixture(t)
			client := f.client()
			ctx := t.Context()
			if tc.rerunOf != "" {
				f.seedRun(tc.rerunOf, f.now.Add(-time.Hour), domain.Failed, domain.CollectionNotStarted, nil)
			}
			f.docker.EXPECT().InspectService(gomock.Any(), f.service.ID).Return(f.service, nil)
			f.expectObservation(f.service)
			f.docker.EXPECT().UpdateService(gomock.Any(), f.service.ID, f.service.Version, gomock.Any()).Return(nil)

			response, err := client.StartRun(ctx, &pb.StartRunRequest{
				JobId: f.job.ID, ServiceId: f.service.ID, ServiceVersion: &f.service.Version.Index,
				Source: "web", RerunOf: tc.rerunOf, IdempotencyKey: "launch",
			})
			require.NoError(t, err)
			assert.Equal(t, string(tc.source), response.GetRun().GetTriggerSource())
			assert.Equal(t, tc.rerunOf, response.GetRun().GetRerunOf())
			run, err := f.store.Run(ctx, response.GetRun().GetRunId())
			require.NoError(t, err)
			assert.Equal(t, tc.source, run.TriggerSource)
			assert.Nil(t, run.Actor)
		})
	}
}

func TestOperatorRPCsUseSafetyChecksAndIdempotency(t *testing.T) {
	f := newFixture(t)
	client := f.client()
	ctx := t.Context()
	f.seedRun("original", f.now.Add(-time.Hour), domain.Failed, domain.CollectionNotStarted, nil)
	f.expectObservation(f.service)
	preview, err := client.GetLaunchPreview(ctx, &pb.GetLaunchPreviewRequest{JobId: f.job.ID, RerunOf: "original"})
	require.NoError(t, err)
	assert.True(t, preview.GetCanStart())
	assert.Nil(t, preview.GetOriginal())
	assert.Equal(t, "snapshot_missing", preview.GetOriginalUnavailableReason())
	assert.Equal(t, "visible_fields_only", preview.GetComparisonScope())
	assert.Equal(t, []string{"database"}, preview.GetCurrent().GetOutputFields())
	assert.Equal(t, "service", preview.GetCurrent().GetRulesSource())
	assert.NotContains(t, preview.String(), "private-label-value")
	assert.NotContains(t, preview.String(), "secret-value")

	start := &pb.StartRunRequest{JobId: f.job.ID, ServiceId: f.service.ID, ServiceVersion: new(uint64(5)), Actor: "a", Source: "manual"}
	_, err = client.StartRun(ctx, start)
	assert.Equal(t, codes.InvalidArgument, status.Code(err))
	start.IdempotencyKey = "start"
	start.ServiceVersion = new(uint64(4))
	f.docker.EXPECT().InspectService(gomock.Any(), f.service.ID).Return(f.service, nil)
	_, err = client.StartRun(ctx, start)
	assertOperationError(t, err, codes.Aborted, "STALE_PREVIEW")
	start.ServiceVersion = new(uint64(5))
	_, err = client.StartRun(ctx, start)
	assertOperationError(t, err, codes.AlreadyExists, "IDEMPOTENCY_CONFLICT")
	start.IdempotencyKey = "launch"
	f.docker.EXPECT().InspectService(gomock.Any(), f.service.ID).Return(f.service, nil)
	f.expectObservation(f.service)
	f.docker.EXPECT().UpdateService(gomock.Any(), f.service.ID, f.service.Version, gomock.Any()).Return(nil)
	launched, err := client.StartRun(ctx, start)
	require.NoError(t, err)
	require.True(t, launched.GetRun().GetHoldsSlot())
	replayed, err := client.StartRun(ctx, start)
	require.NoError(t, err)
	assert.Equal(t, launched.GetRun().GetRunId(), replayed.GetRun().GetRunId())

	run, err := f.store.Run(ctx, launched.GetRun().GetRunId())
	require.NoError(t, err)
	run.Status = domain.Unknown
	require.NoError(t, f.store.SaveRun(ctx, run))
	service := f.service
	service.Version.Index++
	f.expectObservation(service)
	details, err := client.GetRun(ctx, &pb.GetRunRequest{RunId: run.ID})
	require.NoError(t, err)
	require.True(t, details.GetCanResolve())
	assert.Equal(t, uint64(6), details.GetCurrentServiceVersion())

	resolve := &pb.ResolveRunRequest{
		RunId: run.ID, ServiceId: service.ID, ServiceVersion: new(uint64(6)), Reason: " \t", IdempotencyKey: "resolve",
	}
	_, err = client.ResolveRun(ctx, resolve)
	assert.Equal(t, codes.InvalidArgument, status.Code(err))
	resolve.Reason = "verified idle"
	resolve.ServiceVersion = new(uint64(5))
	f.expectObservation(service)
	_, err = client.ResolveRun(ctx, resolve)
	assertOperationError(t, err, codes.Aborted, "STALE_PREVIEW")
	resolve.ServiceVersion = new(uint64(6))
	resolve.IdempotencyKey = "resolve-current"
	f.expectObservation(service)
	resolved, err := client.ResolveRun(ctx, resolve)
	require.NoError(t, err)
	assert.False(t, resolved.GetRun().GetHoldsSlot())
	assert.Equal(t, "unknown", resolved.GetRun().GetStatus())
	audit, err := f.store.AuditByKey(ctx, resolve.IdempotencyKey)
	require.NoError(t, err)
	assert.Nil(t, audit.Actor)
	repeated, err := client.ResolveRun(ctx, resolve)
	require.NoError(t, err)
	assert.Equal(t, resolved.GetRun().GetRunId(), repeated.GetRun().GetRunId())
	resolve.RunId, resolve.IdempotencyKey = "missing", "resolve-missing"
	_, err = client.ResolveRun(ctx, resolve)
	assertOperationError(t, err, codes.NotFound, "INVALID_REQUEST")
}

func assertOperationError(t *testing.T, err error, code codes.Code, reason string) {
	t.Helper()
	got := status.Convert(err)
	require.Equal(t, code, got.Code(), "%v", err)
	require.Len(t, got.Details(), 1)
	detail, ok := got.Details()[0].(*errdetails.ErrorInfo)
	require.True(t, ok)
	assert.Equal(t, reason, detail.GetReason())
}

func TestCoverageReflectsDisabledMappingInWindow(t *testing.T) {
	f := newFixture(t)
	client := f.client()
	ctx := t.Context()

	day1 := time.Date(2026, 5, 1, 1, 0, 0, 0, time.UTC)
	day2 := time.Date(2026, 5, 2, 1, 0, 0, 0, time.UTC)
	f.seedRun("disabled-day1", day1, domain.Succeeded, domain.CollectionDisabled, nil)
	f.seedRun("collected-day2", day2, domain.Succeeded, domain.CollectionCollected, nil)
	f.seedArtifact("collected-day2", "art1", artifacts.Value{Type: artifacts.String, Text: "orders"})

	resp1, err := client.ListRuns(ctx, &pb.ListRunsRequest{
		JobId:     f.job.ID,
		From:      timestamppb.New(time.Date(2026, 5, 1, 0, 0, 0, 0, time.UTC)),
		To:        timestamppb.New(time.Date(2026, 5, 2, 0, 0, 0, 0, time.UTC)),
		FieldName: new("value"), FieldValue: new("users"),
	})
	require.NoError(t, err)
	assert.Empty(t, resp1.GetRuns())
	assert.Equal(t, int64(1), resp1.GetCoverage().GetUnmappedJobs())

	resp2, err := client.ListRuns(ctx, &pb.ListRunsRequest{
		JobId:     f.job.ID,
		From:      timestamppb.New(time.Date(2026, 5, 2, 0, 0, 0, 0, time.UTC)),
		To:        timestamppb.New(time.Date(2026, 5, 3, 0, 0, 0, 0, time.UTC)),
		FieldName: new("value"), FieldValue: new("users"),
	})
	require.NoError(t, err)
	assert.Empty(t, resp2.GetRuns())
	assert.Zero(t, resp2.GetCoverage().GetUnmappedJobs())
}

func TestListRunsPaginatesByScheduledEventTime(t *testing.T) {
	f := newFixture(t)
	client := f.client()
	ctx := t.Context()
	recorded := domain.At(time.Date(2026, 5, 3, 2, 0, 0, 0, time.UTC))
	for _, item := range []struct {
		id  string
		day int
	}{
		{"r1", 1}, {"r2", 2}, {"r3", 3},
	} {
		at := domain.At(time.Date(2026, 5, item.day, 1, 0, 0, 0, time.UTC))
		require.NoError(t, f.store.InsertRun(ctx, domain.Run{
			ID: item.id, JobID: f.job.ID, ServiceID: f.service.ID, Stage: domain.Finished, Status: domain.Missed,
			CollectionStatus: domain.CollectionNotStarted, TriggerSource: domain.Scheduler,
			ScheduledAt: &at, CreatedAt: recorded, UpdatedAt: recorded, FinishedAt: &recorded,
		}))
	}
	var got []string
	cursor := ""
	for {
		page, err := client.ListRuns(ctx, &pb.ListRunsRequest{JobId: f.job.ID, PageSize: 1, Cursor: cursor})
		require.NoError(t, err)
		for _, run := range page.GetRuns() {
			got = append(got, run.GetRunId())
		}
		if page.GetNextCursor() == "" {
			break
		}
		cursor = page.GetNextCursor()
	}
	assert.Equal(t, []string{"r3", "r2", "r1"}, got)
}
