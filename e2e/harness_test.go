package e2e

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/containerd/errdefs"
	"github.com/docker/docker/api/types/swarm"
	"github.com/docker/docker/client"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/status"

	"github.com/swarm-deploy/cron-controller/internal/collector"
	"github.com/swarm-deploy/cron-controller/internal/config"
	"github.com/swarm-deploy/cron-controller/internal/docker"
	"github.com/swarm-deploy/cron-controller/internal/domain"
	"github.com/swarm-deploy/cron-controller/internal/engine"
	"github.com/swarm-deploy/cron-controller/internal/grpcserver"
	"github.com/swarm-deploy/cron-controller/internal/health"
	"github.com/swarm-deploy/cron-controller/internal/metrics"
	"github.com/swarm-deploy/cron-controller/internal/registry"
	"github.com/swarm-deploy/cron-controller/internal/storage"
	"github.com/swarm-deploy/cron-controller/internal/testutil"
	"github.com/swarm-deploy/cron-controller/internal/validator"
	pb "github.com/swarm-deploy/cron-controller/pkg/grpc-api/croncontroller/v1"
)

const (
	minutely     = "* * * * *"
	taskTimeout  = 45 * time.Second
	pollInterval = 200 * time.Millisecond
	testActor    = "swarm-e2e"
)

type swarmFixture struct {
	t      *testing.T
	ctx    context.Context
	docker *docker.SDK
	admin  *client.Client // Test service provisioning and teardown.
	prefix string
	nodeID string
	image  string
	dbPath string
	ids    []string
}

func newSwarmFixture(t *testing.T) *swarmFixture {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 4*time.Minute)
	t.Cleanup(cancel)
	sdk, err := docker.NewClient("")
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, sdk.Close()) })
	admin, err := client.NewClientWithOpts(client.FromEnv, client.WithAPIVersionNegotiation(), client.WithTimeout(10*time.Second))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, admin.Close()) })
	info, err := admin.Info(ctx)
	require.NoError(t, err, "connect to the Docker Swarm manager")
	require.True(t, info.Swarm.ControlAvailable, "the Docker endpoint must be a Swarm manager")
	require.NotEmpty(t, info.Swarm.NodeID)
	image := os.Getenv("CRON_CONTROLLER_E2E_IMAGE")
	if image == "" {
		image = "alpine:3.21"
	}
	f := &swarmFixture{
		t: t, ctx: ctx, docker: sdk, admin: admin, prefix: "e2ecron_" + uuid.NewString() + "_",
		nodeID: info.Swarm.NodeID, image: image, dbPath: filepath.Join(t.TempDir(), "controller.db"),
	}
	t.Cleanup(f.cleanupServices)
	return f
}

func (f *swarmFixture) createService(name, command, schedule string, customize func(*swarm.ServiceSpec)) swarm.Service {
	f.t.Helper()
	spec := swarm.ServiceSpec{
		Annotations: swarm.Annotations{
			Name: f.prefix + name,
			Labels: map[string]string{
				validator.ScheduleLabel:                                schedule,
				"org.swarm-deploy.service.sync.policy.replicasManaged": "false",
			},
		},
		Mode: swarm.ServiceMode{Replicated: &swarm.ReplicatedService{Replicas: new(uint64)}},
		TaskTemplate: swarm.TaskSpec{
			ContainerSpec: &swarm.ContainerSpec{Image: f.image, Command: []string{"sh", "-c", command}},
			RestartPolicy: &swarm.RestartPolicy{Condition: swarm.RestartPolicyConditionNone},
			// Use the daemon with the cached image and an explicit readable log driver.
			Placement: &swarm.Placement{Constraints: []string{"node.id==" + f.nodeID}},
			LogDriver: &swarm.Driver{Name: "json-file"},
		},
	}
	if customize != nil {
		customize(&spec)
	}
	created, err := f.admin.ServiceCreate(f.ctx, spec, swarm.ServiceCreateOptions{})
	require.NoError(f.t, err, "create service %s", spec.Name)
	f.ids = append(f.ids, created.ID)
	return f.inspect(created.ID)
}

func (f *swarmFixture) inspect(id string) swarm.Service {
	f.t.Helper()
	service, err := f.docker.InspectService(f.ctx, id)
	require.NoError(f.t, err)
	return service
}

func (f *swarmFixture) tasks(id string) []swarm.Task {
	f.t.Helper()
	tasks, err := f.docker.ListTasks(f.ctx, id)
	require.NoError(f.t, err)
	return tasks
}

// Limit discovery to this fixture's services even when the daemon hosts other cron jobs.
type scopedSwarm struct {
	docker.Client
	prefix string
}

func (s scopedSwarm) ListServices(ctx context.Context) ([]swarm.Service, error) {
	services, err := s.Client.ListServices(ctx)
	return slices.DeleteFunc(services, func(service swarm.Service) bool {
		return !strings.HasPrefix(service.Spec.Name, s.prefix)
	}), err
}

func (f *swarmFixture) cleanupServices() {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if f.t.Failed() {
		f.logServices(ctx)
	}
	// Include prefix matches even if creation reached Swarm without returning an ID.
	pending := make(map[string]struct{}, len(f.ids))
	for _, id := range f.ids {
		pending[id] = struct{}{}
	}
	ticker := time.NewTicker(pollInterval)
	defer ticker.Stop()
	var lastErr error
	for {
		services, listErr := f.ownedServices(ctx)
		lastErr = listErr
		for _, service := range services {
			pending[service.ID] = struct{}{}
		}
		for id := range pending {
			err := f.admin.ServiceRemove(ctx, id)
			if err == nil || errdefs.IsNotFound(err) {
				delete(pending, id)
			} else {
				lastErr = errors.Join(lastErr, err)
			}
		}
		if lastErr == nil && len(services) == 0 && len(pending) == 0 {
			return
		}
		select {
		case <-ctx.Done():
			f.t.Errorf("cleanup of %s did not converge, remaining service IDs %v, last Docker error %v",
				f.prefix, pending, lastErr)
			return
		case <-ticker.C:
		}
	}
}

func (f *swarmFixture) ownedServices(ctx context.Context) ([]swarm.Service, error) {
	return (scopedSwarm{Client: f.docker, prefix: f.prefix}).ListServices(ctx)
}

func (f *swarmFixture) logServices(ctx context.Context) {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	services, err := f.ownedServices(ctx)
	f.t.Logf("Swarm inventory for %s before cleanup: %d services, error %v", f.prefix, len(services), err)
	for _, service := range services {
		f.t.Logf("service %s id=%s version=%d mode=%+v force_update=%d update=%+v",
			service.Spec.Name, service.ID, service.Version.Index, service.Spec.Mode,
			service.Spec.TaskTemplate.ForceUpdate, service.UpdateStatus)
		tasks, taskErr := f.docker.ListTasks(ctx, service.ID)
		if taskErr != nil {
			f.t.Logf("list tasks for %s: %v", service.ID, taskErr)
		}
		for _, task := range tasks {
			f.t.Logf("task %s desired=%s force_update=%d status=%+v container=%+v",
				task.ID, task.DesiredState, task.Spec.ForceUpdate, task.Status, task.Status.ContainerStatus)
		}
	}
}

type controller struct {
	fixture *swarmFixture
	engine  *engine.Engine
	store   *storage.Store
	rpc     pb.CronControllerServiceClient
	handler http.Handler
	stop    func()
}

func (f *swarmFixture) startController(client docker.Client) *controller {
	f.t.Helper()
	lock, err := storage.AcquireLock(f.dbPath)
	require.NoError(f.t, err)
	store, err := storage.Open(f.ctx, f.dbPath)
	if err != nil {
		require.NoError(f.t, errors.Join(err, lock.Close()))
	}

	instruments := metrics.New()
	logger := slog.New(slog.NewTextHandler(os.Stderr, nil))
	scoped := scopedSwarm{Client: client, prefix: f.prefix}
	scheduler := engine.New(store, scoped, engine.Options{
		Timezone: "UTC", RetentionDays: 30, Now: time.Now, Logger: logger, Metrics: instruments,
	})
	closeStorage := sync.OnceFunc(func() { require.NoError(f.t, errors.Join(store.Close(), lock.Close())) })
	f.t.Cleanup(closeStorage)
	require.NoError(f.t, scheduler.Start(f.ctx))

	registries := registry.New(nil)
	worker := collector.New(store, scoped, registries, logger, time.Now)
	ctx, cancel := context.WithCancel(f.ctx)
	workerDone := make(chan error, 1)
	stop := sync.OnceFunc(func() {
		cancel()
		workerErr := <-workerDone
		registries.Close()
		require.NoError(f.t, workerErr)
	})
	f.t.Cleanup(stop)

	// Drive the production Poll and Discover entry points explicitly for precise
	// observation ordering around task exits and the operator's metadata update.
	go func() { workerDone <- worker.Serve(ctx) }()
	api := grpcserver.New(store, scheduler, worker)
	rpc, stopRPC := startRPC(f.t, f.ctx, api)
	c := &controller{
		fixture: f, engine: scheduler, store: store, rpc: rpc,
		handler: health.Handler(scheduler.Ready, scheduler.LastReconcile, scoped.Ping, store.CheckWritable, instruments.Handler()),
		stop: func() {
			stopRPC()
			stop()
			closeStorage()
		},
	}
	return c
}

func startRPC(t *testing.T, ctx context.Context, api *grpcserver.Server) (pb.CronControllerServiceClient, func()) {
	t.Helper()
	const serverName, clientName = "cron-controller.test", "cron-client.test"
	ca := testutil.NewCA(t)
	_, certFile, keyFile := ca.Issue(t, []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}, serverName)
	identity, _, _ := ca.Issue(t, []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}, clientName)
	server, err := api.Listener(config.TLS{
		CertFile: certFile, KeyFile: keyFile, ClientCAFile: ca.File, ClientDNSName: clientName,
	})
	require.NoError(t, err)
	listener, err := (&net.ListenConfig{}).Listen(ctx, "tcp", "127.0.0.1:0")
	require.NoError(t, err)
	done := make(chan error, 1)
	go func() { done <- server.Serve(listener) }()
	stop := sync.OnceFunc(func() {
		server.Stop()
		serveErr := <-done
		if !errors.Is(serveErr, grpc.ErrServerStopped) {
			require.NoError(t, serveErr)
		}
	})
	t.Cleanup(stop)
	conn, err := grpc.NewClient(listener.Addr().String(), grpc.WithTransportCredentials(credentials.NewTLS(&tls.Config{
		MinVersion: tls.VersionTLS13, RootCAs: ca.Pool, ServerName: serverName, Certificates: []tls.Certificate{identity},
	})))
	require.NoError(t, err)
	closeConn := sync.OnceFunc(func() { require.NoError(t, conn.Close()) })
	t.Cleanup(closeConn)
	return pb.NewCronControllerServiceClient(conn), func() {
		closeConn()
		stop()
	}
}

func (c *controller) job(serviceID string) *pb.Job {
	f := c.fixture
	f.t.Helper()
	jobs, err := c.rpc.ListJobs(f.ctx, &pb.ListJobsRequest{})
	require.NoError(f.t, err)
	for _, job := range jobs.GetJobs() {
		if job.GetCurrentServiceId() == serviceID {
			return job
		}
	}
	f.t.Fatalf("service %s has no discovered job: %v", serviceID, jobs)
	return nil
}

func (c *controller) startRequest(job *pb.Job, key string) *pb.StartRunRequest {
	f := c.fixture
	f.t.Helper()
	service := f.inspect(job.GetCurrentServiceId())
	return &pb.StartRunRequest{
		JobId: job.GetJobId(), ServiceId: service.ID, ServiceVersion: &service.Version.Index,
		Actor: testActor, Source: string(domain.Manual), IdempotencyKey: key,
	}
}

func (c *controller) startRun(job *pb.Job, key string) *pb.Run {
	f := c.fixture
	f.t.Helper()
	result, err := c.rpc.StartRun(f.ctx, c.startRequest(job, key))
	require.NoError(f.t, err)
	require.NotEmpty(f.t, result.GetRun().GetRunId())
	return result.GetRun()
}

func (c *controller) getRun(id string) *pb.GetRunResponse {
	f := c.fixture
	f.t.Helper()
	result, err := c.rpc.GetRun(f.ctx, &pb.GetRunRequest{RunId: id})
	require.NoError(f.t, err)
	return result
}

func (c *controller) listRuns(request *pb.ListRunsRequest) []*pb.Run {
	f := c.fixture
	f.t.Helper()
	result, err := c.rpc.ListRuns(f.ctx, request)
	require.NoError(f.t, err)
	return result.GetRuns()
}

func (c *controller) poll() {
	c.fixture.t.Helper()
	require.NoError(c.fixture.t, c.engine.Poll(c.fixture.ctx))
}

func (c *controller) dueRun(jobID string, at time.Time) domain.Run {
	f := c.fixture
	f.t.Helper()
	run, err := c.store.RunForDue(f.ctx, jobID, domain.At(at))
	require.NoError(f.t, err)
	require.Equal(f.t, domain.Scheduler, run.TriggerSource)
	return run
}

func (c *controller) setDue(jobID string, at time.Time) {
	f := c.fixture
	f.t.Helper()
	job, err := c.store.Job(f.ctx, jobID)
	require.NoError(f.t, err)
	stamped := domain.At(at)
	job.NextDueAt = &stamped
	require.NoError(f.t, c.store.SaveJob(f.ctx, job))
}

func (c *controller) deferSchedule(jobID string) {
	c.fixture.t.Helper()
	c.setDue(jobID, time.Now().UTC().Truncate(time.Minute).Add(5*time.Minute))
}

func (c *controller) waitForStatus(id string, want domain.Status) *pb.GetRunResponse {
	f := c.fixture
	f.t.Helper()
	var result *pb.GetRunResponse
	f.wait(taskTimeout, fmt.Sprintf("run %s to reach %s", id, want), func() bool {
		c.poll()
		result = c.getRun(id)
		run := result.GetRun()
		if run.GetStatus() == string(want) {
			return true
		}
		require.True(f.t, run.GetHoldsSlot(), "run ended before reaching %s: %v", want, result)
		return false
	})
	return result
}

func (c *controller) scrapeMetrics() string {
	f := c.fixture
	f.t.Helper()
	result := httptest.NewRecorder()
	c.handler.ServeHTTP(result, httptest.NewRequestWithContext(f.ctx, http.MethodGet, "/metrics", nil))
	require.Equal(f.t, http.StatusOK, result.Code)
	return result.Body.String()
}

func (f *swarmFixture) wait(timeout time.Duration, description string, condition func() bool) {
	f.t.Helper()
	ctx, cancel := context.WithTimeout(f.ctx, timeout)
	defer cancel()
	ticker := time.NewTicker(pollInterval)
	defer ticker.Stop()
	for !condition() {
		select {
		case <-ctx.Done():
			f.t.Fatalf("waiting for %s: %v", description, ctx.Err())
		case <-ticker.C:
		}
	}
}

func requireRPCError(t *testing.T, err error, code codes.Code, reason domain.Code, blocker string) {
	t.Helper()
	require.Error(t, err)
	result := status.Convert(err)
	require.Equal(t, code, result.Code(), "%v", err)
	require.Equal(t, string(reason), result.Message())
	require.Len(t, result.Details(), 1)
	detail, ok := result.Details()[0].(*errdetails.ErrorInfo)
	require.True(t, ok, "missing ErrorInfo: %v", err)
	require.Equal(t, strings.ToUpper(string(reason)), detail.GetReason())
	require.Equal(t, blocker, detail.GetMetadata()["blocking_run_id"])
}
