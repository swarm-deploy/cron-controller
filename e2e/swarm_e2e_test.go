package e2e

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"

	"github.com/docker/docker/api/types/swarm"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/proto"

	"github.com/swarm-deploy/cron-controller/internal/artifacts"
	"github.com/swarm-deploy/cron-controller/internal/docker"
	"github.com/swarm-deploy/cron-controller/internal/domain"
	"github.com/swarm-deploy/cron-controller/internal/storage"
	pb "github.com/swarm-deploy/cron-controller/pkg/grpc-api/croncontroller/v1"
)

func TestSwarmE2E(t *testing.T) {
	if os.Getenv("CRON_CONTROLLER_E2E") != "1" {
		t.Skip("set CRON_CONTROLLER_E2E=1 to run against a Docker Swarm manager")
	}
	t.Run("scheduled_fast_exit", testScheduledFastExit)
	t.Run("invalid_service_specs", testInvalidServiceSpecs)
	t.Run("overlap_and_restart_replay", testOverlapAndRestartReplay)
	t.Run("uncertain_dispatch_and_resolution", testUncertainDispatchAndResolution)
	t.Run("failed_run_artifacts_and_logs", testFailedRunArtifactsAndLogs)
	t.Run("process_lock", testProcessLock)
}

func testScheduledFastExit(t *testing.T) {
	f := newSwarmFixture(t)
	service := f.createService("fast", "exit 0", minutely, nil)
	c := f.startController(f.docker)
	job := c.job(service.ID)
	require.Empty(t, job.GetSpecError())
	require.Equal(t, minutely, job.GetScheduleExpr())
	require.Empty(t, f.tasks(service.ID), "startup must leave the zero-replica job idle")
	require.Empty(t, c.listRuns(&pb.ListRunsRequest{JobId: job.GetJobId()}))
	current := f.inspect(service.ID)
	require.Zero(t, *current.Spec.Mode.Replicated.Replicas)
	require.Equal(t, service.Version, current.Version)

	var firstRunID, firstTaskID string
	for execution := range 2 {
		job = c.job(service.ID)
		require.NotNil(t, job.GetNextDueAt())
		at := job.GetNextDueAt().AsTime()
		require.Equal(t, at.Truncate(time.Minute), at)
		f.wait(time.Minute+10*time.Second, "the next UTC minute boundary", func() bool {
			return !time.Now().Before(at)
		})
		c.poll()
		run := c.dueRun(job.GetJobId(), at)
		require.Equal(t, domain.Pending, run.Status)
		require.Equal(t, domain.Dispatched, run.Stage)
		if execution == 0 {
			firstRunID = run.ID
		} else {
			require.NotEqual(t, firstRunID, run.ID)
		}

		// Inspect Swarm directly until the new task has already exited. The
		// controller's next poll then sees it for the first time as complete.
		forceUpdate := service.Spec.TaskTemplate.ForceUpdate + uint64(execution+1)
		var completed swarm.Task
		f.wait(taskTimeout, "the exit-0 task to complete in Swarm", func() bool {
			for _, task := range f.tasks(service.ID) {
				if task.Spec.ForceUpdate == forceUpdate && task.Status.State == swarm.TaskStateComplete {
					completed = task
					return true
				}
			}
			return false
		})
		result := c.waitForStatus(run.ID, domain.Succeeded)
		require.False(t, result.GetRun().GetHoldsSlot())
		require.Equal(t, at, result.GetRun().GetScheduledAt().AsTime())
		require.Len(t, result.GetTasks(), 1)
		task := result.GetTasks()[0]
		require.Equal(t, completed.ID, task.GetTaskId())
		require.Nil(t, task.GetStartedAt(), "the controller observed the task only after it exited")
		require.NotNil(t, task.ExitCode)
		require.Zero(t, task.GetExitCode())
		if execution == 0 {
			firstTaskID = task.GetTaskId()
		} else {
			require.NotEqual(t, firstTaskID, task.GetTaskId())
		}
		current = f.inspect(service.ID)
		require.Equal(t, uint64(1), *current.Spec.Mode.Replicated.Replicas, "completion must leave replicas at one")
		require.Equal(t, forceUpdate, current.Spec.TaskTemplate.ForceUpdate)
	}
	require.Len(t, c.listRuns(&pb.ListRunsRequest{JobId: job.GetJobId()}), 2)
}

func testInvalidServiceSpecs(t *testing.T) {
	f := newSwarmFixture(t)
	cases := []struct {
		name      string
		customize func(*swarm.ServiceSpec)
		want      domain.Code
	}{
		{
			name: "restart",
			customize: func(spec *swarm.ServiceSpec) {
				spec.TaskTemplate.RestartPolicy.Condition = swarm.RestartPolicyConditionOnFailure
			},
			want: domain.RestartPolicyMustBeNone,
		},
		{
			name: "rollback",
			customize: func(spec *swarm.ServiceSpec) {
				spec.UpdateConfig = &swarm.UpdateConfig{FailureAction: swarm.UpdateFailureActionRollback}
			},
			want: domain.AutomaticRollback,
		},
	}
	services := make([]swarm.Service, 0, len(cases))
	for _, tc := range cases {
		services = append(services, f.createService(tc.name, "exit 1", minutely, tc.customize))
	}
	c := f.startController(f.docker)
	for i, tc := range cases {
		service := services[i]
		job := c.job(service.ID)
		require.Equal(t, string(tc.want), job.GetSpecError(), tc.name)
		require.NotNil(t, job.GetNextDueAt(), tc.name)
		_, err := c.rpc.StartRun(f.ctx, c.startRequest(job, tc.name))
		requireRPCError(t, err, codes.FailedPrecondition, tc.want, "")
		at := time.Now().UTC()
		c.setDue(job.GetJobId(), at)
		c.poll()
		require.Equal(t, service.Version, f.inspect(service.ID).Version, tc.name)
		require.Empty(t, f.tasks(service.ID), tc.name)
		skipped := c.dueRun(job.GetJobId(), at)
		require.Equal(t, domain.Skipped, skipped.Status, tc.name)
		require.NotNil(t, skipped.Reason, tc.name)
		require.Equal(t, tc.want, *skipped.Reason, tc.name)
	}
}

func testOverlapAndRestartReplay(t *testing.T) {
	f := newSwarmFixture(t)
	service := f.createService("overlap", "sleep 8; exit 0", minutely, nil)
	c := f.startController(f.docker)
	job := c.job(service.ID)
	// Keep the initial launch independent of the wall-clock phase.
	c.deferSchedule(job.GetJobId())
	active := c.startRun(job, "first")
	result := c.waitForStatus(active.GetRunId(), domain.Executing)
	require.Len(t, result.GetTasks(), 1)
	require.Equal(t, string(swarm.TaskStateRunning), result.GetTasks()[0].GetState())

	_, err := c.rpc.StartRun(f.ctx, c.startRequest(job, "while-running"))
	requireRPCError(t, err, codes.FailedPrecondition, domain.PreviousActive, active.GetRunId())
	requireSkipped(t, c, job.GetJobId(), domain.PreviousActive, active.GetRunId())
	// Give the second operator launch and restart their own controlled window.
	c.deferSchedule(job.GetJobId())
	c.waitForStatus(active.GetRunId(), domain.Succeeded)

	request := c.startRequest(job, "persist-across-restart")
	started, err := c.rpc.StartRun(f.ctx, request)
	require.NoError(t, err)
	id := started.GetRun().GetRunId()
	require.NotEmpty(t, id)
	require.NotEqual(t, active.GetRunId(), id)
	c.waitForStatus(id, domain.Succeeded)
	taskIDs := swarmTaskIDs(f.tasks(service.ID))
	require.Len(t, taskIDs, 2)
	version := f.inspect(service.ID).Version
	c.stop()

	restarted := f.startController(f.docker)
	replay, err := restarted.rpc.StartRun(f.ctx, request)
	require.NoError(t, err)
	require.Equal(t, id, replay.GetRun().GetRunId())
	different := proto.CloneOf(request)
	different.Actor = "different-operator"
	_, err = restarted.rpc.StartRun(f.ctx, different)
	requireRPCError(t, err, codes.AlreadyExists, domain.IdempotencyConflict, "")
	restarted.poll()
	require.Equal(t, version, f.inspect(service.ID).Version)
	require.ElementsMatch(t, taskIDs, swarmTaskIDs(f.tasks(service.ID)))
	require.Len(t, restarted.listRuns(&pb.ListRunsRequest{JobId: job.GetJobId()}), 3)
}

func swarmTaskIDs(tasks []swarm.Task) []string {
	ids := make([]string, 0, len(tasks))
	for _, task := range tasks {
		ids = append(ids, task.ID)
	}
	return ids
}

func requireSkipped(t *testing.T, c *controller, jobID string, reason domain.Code, blocker string) {
	t.Helper()
	// Seed a due timestamp within the scheduler's minute of grace.
	now := time.Now().UTC()
	c.setDue(jobID, now)
	c.poll()
	skipped := c.dueRun(jobID, now)
	require.Equal(t, domain.Skipped, skipped.Status)
	require.NotNil(t, skipped.Reason)
	require.Equal(t, reason, *skipped.Reason)
	require.NotNil(t, skipped.BlockingRunID)
	require.Equal(t, blocker, *skipped.BlockingRunID)
	require.False(t, skipped.HoldsSlot)
}

type uncertainDispatch struct {
	docker.Client
	missNextUpdate bool
}

func (d *uncertainDispatch) UpdateService(ctx context.Context, id string, version swarm.Version, spec swarm.ServiceSpec) error {
	if d.missNextUpdate {
		d.missNextUpdate = false
		// Model an ambiguous timeout before the write reaches the daemon.
		// The controller sees a transport failure and has to prove whether it is safe to release.
		return context.DeadlineExceeded
	}
	return d.Client.UpdateService(ctx, id, version, spec)
}

func testUncertainDispatchAndResolution(t *testing.T) {
	f := newSwarmFixture(t)
	service := f.createService("uncertain", "exit 0", minutely, nil)
	c := f.startController(&uncertainDispatch{Client: f.docker, missNextUpdate: true})
	job := c.job(service.ID)
	unknown := c.startRun(job, "uncertain-update")
	id := unknown.GetRunId()
	require.Equal(t, string(domain.Unknown), unknown.GetStatus())
	require.Equal(t, string(domain.DispatchUncertain), unknown.GetReason())
	require.True(t, unknown.GetHoldsSlot())
	series := fmt.Sprintf("cron_jobs_blocked{job_id=%q,reason=%q}", job.GetJobId(), domain.PreviousUncertain)
	require.Contains(t, c.scrapeMetrics(), series+" 1\n")

	_, err := c.rpc.StartRun(f.ctx, c.startRequest(job, "while-uncertain"))
	requireRPCError(t, err, codes.FailedPrecondition, domain.PreviousUncertain, id)
	requireSkipped(t, c, job.GetJobId(), domain.PreviousUncertain, id)
	require.True(t, c.getRun(id).GetRun().GetHoldsSlot())

	idle := f.inspect(service.ID)
	require.Equal(t, service.Version, idle.Version)
	require.Zero(t, *idle.Spec.Mode.Replicated.Replicas)
	require.Empty(t, f.tasks(service.ID))
	resolve := &pb.ResolveRunRequest{
		RunId: id, ServiceId: service.ID, ServiceVersion: &idle.Version.Index,
		Actor: testActor, Reason: "verified idle service", IdempotencyKey: "resolve-old-version",
	}
	_, err = c.rpc.ResolveRun(f.ctx, resolve)
	requireRPCError(t, err, codes.FailedPrecondition, domain.UnsafeResolution, "")

	idle.Spec.Labels["com.example.bump"] = "1"
	require.NoError(t, f.docker.UpdateService(f.ctx, idle.ID, idle.Version, idle.Spec))
	bumped := f.inspect(service.ID)
	require.Greater(t, bumped.Version.Index, idle.Version.Index)
	require.Zero(t, *bumped.Spec.Mode.Replicated.Replicas)
	require.Empty(t, f.tasks(service.ID))
	resolve.ServiceVersion, resolve.IdempotencyKey = &bumped.Version.Index, "resolve-bumped-version"
	result, err := c.rpc.ResolveRun(f.ctx, resolve)
	require.NoError(t, err)
	require.Equal(t, id, result.GetRun().GetRunId())
	require.Equal(t, string(domain.Unknown), result.GetRun().GetStatus())
	require.False(t, result.GetRun().GetHoldsSlot())
	require.Equal(t, string(domain.Resolved), result.GetRun().GetReason())
	require.Contains(t, c.scrapeMetrics(), series+" 0\n")

	require.NoError(t, f.admin.ServiceRemove(f.ctx, service.ID))
	require.NoError(t, c.engine.Discover(f.ctx))
	require.False(t, c.job(service.ID).GetServiceExists())
	require.NotContains(t, c.scrapeMetrics(), job.GetJobId())
}

func testFailedRunArtifactsAndLogs(t *testing.T) {
	f := newSwarmFixture(t)
	lines := []string{
		`{"event":"backup_stored","database":"users","size_bytes":12845056,"object_key":"users.sql"}`,
		`{"event":"backup_stored","database":"orders","size_bytes":7340032,"object_key":"orders.sql"}`,
		`{"event":"cleanup_failed","database":"orders"}`,
	}
	script := "printf '%s\\n' '" + strings.Join(lines, "' '") + "'; exit 1"
	service := f.createService("postgres-backup", script, minutely, func(spec *swarm.ServiceSpec) {
		spec.Labels[artifacts.MatchLabel] = "event: backup_stored"
		spec.Labels[artifacts.MappingLabel] = `{"database":"db_name","object_key":"object_key","size_bytes":"size_bytes"}`
	})
	c := f.startController(f.docker)
	job := c.job(service.ID)
	require.Empty(t, job.GetMappingError())
	c.deferSchedule(job.GetJobId())
	id := c.startRun(job, "backup").GetRunId()
	result := c.waitForStatus(id, domain.Failed)
	require.Equal(t, string(domain.TaskFailed), result.GetRun().GetReason())
	require.Len(t, result.GetTasks(), 1)
	task := result.GetTasks()[0]
	require.NotNil(t, task.ExitCode)
	require.Equal(t, int64(1), task.GetExitCode())

	f.wait(taskTimeout, "artifact collection to finish", func() bool {
		result = c.getRun(id)
		state := result.GetRun().GetCollectionStatus()
		if state == string(domain.CollectionCollected) {
			return true
		}
		require.Equal(t, string(domain.CollectionPending), state, "%v", result)
		return false
	})
	require.Len(t, result.GetArtifacts(), 2)
	projected, err := c.rpc.ListRunArtifacts(f.ctx, &pb.ListRunArtifactsRequest{RunId: id})
	require.NoError(t, err)
	require.Len(t, projected.GetArtifacts(), 2)
	require.Empty(t, projected.GetNextCursor())
	require.ElementsMatch(t, []string{"db_name", "object_key", "size_bytes"}, projected.GetOutputFields())
	requireBackupArtifacts(t, projected.GetArtifacts(), id, task.GetTaskId())
	requireBackupFilters(t, c, job.GetJobId(), id)
	requireTaskLogTail(t, c, id, task.GetTaskId(), lines, int32(len(lines)))
	requireTaskLogTail(t, c, id, task.GetTaskId(), lines[1:], 2)
}

func requireBackupArtifacts(t *testing.T, projected []*pb.Artifact, runID, taskID string) {
	t.Helper()
	wantBytes := map[string]string{"users": "12845056", "orders": "7340032"}
	databases := make([]string, 0, len(projected))
	for _, artifact := range projected {
		require.Equal(t, runID, artifact.GetRunId())
		require.Equal(t, taskID, artifact.GetTaskId())
		require.Equal(t, "stdout", artifact.GetStream())
		fields := artifact.GetFields()
		require.Len(t, fields, 3)
		db := fields["db_name"].GetValue()
		databases = append(databases, db)
		require.Equal(t, "string", fields["db_name"].GetType())
		require.Equal(t, db+".sql", fields["object_key"].GetValue())
		require.Equal(t, "number", fields["size_bytes"].GetType())
		require.Equal(t, wantBytes[db], fields["size_bytes"].GetValue())
	}
	require.ElementsMatch(t, []string{"users", "orders"}, databases)
}

func requireBackupFilters(t *testing.T, c *controller, jobID, runID string) {
	t.Helper()
	filters := []struct {
		name, kind, value string
		count             int
	}{
		{name: "db_name", kind: "string", value: "users", count: 1},
		{name: "size_bytes", kind: "number", value: "12845056", count: 1},
		{name: "size_bytes", kind: "string", value: "12845056", count: 0},
	}
	for _, filter := range filters {
		runs := c.listRuns(&pb.ListRunsRequest{
			JobId: jobID, FieldName: &filter.name, FieldType: filter.kind, FieldValue: &filter.value,
		})
		require.Len(t, runs, filter.count, "%+v", filter)
		for _, run := range runs {
			require.Equal(t, runID, run.GetRunId())
			require.Equal(t, string(domain.Failed), run.GetStatus())
			require.Equal(t, string(domain.CollectionCollected), run.GetCollectionStatus())
		}
	}
}

func requireTaskLogTail(t *testing.T, c *controller, runID, taskID string, want []string, tail int32) {
	t.Helper()
	logs, err := c.rpc.GetTaskLogs(c.fixture.ctx, &pb.GetTaskLogsRequest{RunId: runID, TaskId: taskID, Tail: tail})
	require.NoError(t, err)
	require.Equal(t, "available", logs.GetAvailability(), "%v", logs)
	require.False(t, logs.GetTruncated(), "%v", logs)
	require.Len(t, logs.GetLines(), len(want))
	for i, line := range logs.GetLines() {
		require.Equal(t, want[i], line.GetText())
		require.Equal(t, "stdout", line.GetStream())
		require.NotNil(t, line.GetTimestamp())
	}
}

const lockProbeDB = "CRON_CONTROLLER_E2E_LOCK_PROBE_DB"

func testProcessLock(t *testing.T) {
	f := newSwarmFixture(t)
	f.startController(f.docker)
	binary, err := os.Executable()
	require.NoError(t, err)
	ctx, cancel := context.WithTimeout(f.ctx, 5*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, binary, "-test.v", "-test.run=^TestSwarmE2ELockProbe$")
	cmd.Env = append(os.Environ(), lockProbeDB+"="+f.dbPath)
	output, err := cmd.CombinedOutput()
	require.NoError(t, ctx.Err(), "lock probe must fail immediately: %s", output)
	require.NoError(t, err, "%s", output)
	require.Contains(t, string(output), "--- PASS: TestSwarmE2ELockProbe")
}

func TestSwarmE2ELockProbe(t *testing.T) {
	if os.Getenv("CRON_CONTROLLER_E2E") != "1" {
		t.Skip("requires CRON_CONTROLLER_E2E=1")
	}
	path := os.Getenv(lockProbeDB)
	if path == "" {
		t.Skip("lock probe is invoked by the parent E2E test")
	}
	lock, err := storage.AcquireLock(path)
	if lock != nil {
		t.Cleanup(func() { require.NoError(t, lock.Close()) })
	}
	require.ErrorIs(t, err, storage.ErrLockContention)
}
