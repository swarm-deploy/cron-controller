package engine

import (
	"context"
	"io"
	"log/slog"
	"path/filepath"
	"testing"
	"time"

	"github.com/docker/docker/api/types/swarm"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"github.com/swarm-deploy/cron-controller/internal/docker/mockdocker"
	"github.com/swarm-deploy/cron-controller/internal/domain"
	"github.com/swarm-deploy/cron-controller/internal/storage"
	"github.com/swarm-deploy/cron-controller/internal/validator"
)

type fixture struct {
	t      *testing.T
	ctx    context.Context
	now    time.Time
	path   string
	docker *mockdocker.MockClient
	store  *storage.Store
	engine *Engine
}

func newFixture(t *testing.T) *fixture {
	t.Helper()
	ctx := t.Context()
	path := filepath.Join(t.TempDir(), "controller.db")
	lock, err := storage.AcquireLock(path)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, lock.Close()) })
	store, err := storage.Open(ctx, path)
	require.NoError(t, err)
	f := &fixture{
		t: t, ctx: ctx, now: time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC), store: store, path: path,
		docker: mockdocker.NewMockClient(gomock.NewController(t)),
	}
	t.Cleanup(func() { require.NoError(t, f.store.Close()) })
	f.engine = f.freshEngine()
	return f
}

func (f *fixture) freshEngine() *Engine {
	return New(f.store, f.docker, Options{
		Timezone: "UTC", RetentionDays: 90, DiscoveryInterval: 30 * time.Second,
		PollInterval: 2 * time.Second, Now: func() time.Time { return f.now },
		Logger: slog.New(slog.NewJSONHandler(io.Discard, nil)),
	})
}

func (f *fixture) expectStartup(services ...swarm.Service) {
	f.t.Helper()
	gomock.InOrder(
		f.docker.EXPECT().SwarmClusterID(f.ctx).Return("cluster", nil),
		f.docker.EXPECT().ListServices(f.ctx).Return(services, nil),
	)
}

func (f *fixture) start(services ...swarm.Service) domain.Job {
	f.t.Helper()
	f.expectStartup(services...)
	require.NoError(f.t, f.engine.Start(f.ctx))
	jobs, err := f.store.Jobs(f.ctx)
	require.NoError(f.t, err)
	require.Len(f.t, jobs, 1)
	return jobs[0]
}

func (f *fixture) expectObservation(svc swarm.Service, nodes []swarm.Node, tasks ...swarm.Task) {
	f.t.Helper()
	calls := []any{
		f.docker.EXPECT().InspectService(gomock.Any(), svc.ID).Return(svc, nil),
		f.docker.EXPECT().ListTasks(gomock.Any(), svc.ID).Return(tasks, nil),
	}
	for _, node := range nodes {
		calls = append(calls, f.docker.EXPECT().InspectNode(gomock.Any(), node.ID).Return(node, nil))
	}
	calls = append(calls, f.docker.EXPECT().InspectService(gomock.Any(), svc.ID).Return(svc, nil))
	gomock.InOrder(calls...)
}

func (f *fixture) launch(job domain.Job, svc swarm.Service, dispatchErr error) (domain.Run, swarm.Service) {
	f.t.Helper()
	f.docker.EXPECT().InspectService(f.ctx, svc.ID).Return(svc, nil)
	f.expectObservation(svc, nil)
	var update swarm.ServiceSpec
	f.docker.EXPECT().UpdateService(f.ctx, svc.ID, svc.Version, gomock.Any()).
		DoAndReturn(func(_ context.Context, _ string, _ swarm.Version, spec swarm.ServiceSpec) error {
			update = spec
			return dispatchErr
		})
	run, err := f.engine.StartRun(f.ctx, request(job, svc, "launch"))
	require.NoError(f.t, err)
	svc.Spec = update
	svc.Version.Index++
	return run, svc
}

func service(replicas uint64) swarm.Service {
	return swarm.Service{
		ID: "service", Meta: swarm.Meta{Version: swarm.Version{Index: 100}},
		Spec: swarm.ServiceSpec{
			Annotations: swarm.Annotations{
				Name: "scheduled", Labels: map[string]string{validator.ScheduleLabel: "* * * * *"},
			},
			Mode: swarm.ServiceMode{Replicated: &swarm.ReplicatedService{Replicas: &replicas}},
			TaskTemplate: swarm.TaskSpec{
				ContainerSpec: &swarm.ContainerSpec{Image: "busybox:1", Env: []string{"TOKEN=secret-value"}},
				RestartPolicy: &swarm.RestartPolicy{Condition: swarm.RestartPolicyConditionNone},
				Runtime:       swarm.RuntimeContainer,
				ForceUpdate:   10,
			},
		},
	}
}

func readyNode(id string) swarm.Node {
	return swarm.Node{
		ID: id, Status: swarm.NodeStatus{State: swarm.NodeStateReady},
		Description: swarm.NodeDescription{Platform: swarm.Platform{OS: "linux", Architecture: "amd64"}},
	}
}

func taskFor(svc swarm.Service, id string, created time.Time, state swarm.TaskState) swarm.Task {
	task := swarm.Task{
		ID: id, ServiceID: svc.ID, Slot: 1, NodeID: "node", DesiredState: swarm.TaskStateRunning,
		Meta: swarm.Meta{CreatedAt: created}, Spec: svc.Spec.TaskTemplate,
		Status: swarm.TaskStatus{State: state, Timestamp: created.Add(time.Second)},
	}
	task.Spec.Runtime = "" // Swarm omits the runtime on container tasks.
	if state == swarm.TaskStateShutdown {
		task.DesiredState = swarm.TaskStateShutdown
	}
	return task
}

func request(job domain.Job, svc swarm.Service, key string) StartRunRequest {
	return StartRunRequest{JobID: job.ID, ServiceID: svc.ID, ServiceVersion: svc.Version.Index, IdempotencyKey: key}
}
