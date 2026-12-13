package engine

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/docker/docker/api/types/swarm"
	"github.com/docker/docker/errdefs"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"github.com/swarm-deploy/cron-controller/internal/domain"
)

func TestTaskTerminalOutcomes(t *testing.T) {
	for _, tc := range []struct {
		name   string
		state  swarm.TaskState
		update swarm.UpdateState
		status domain.Status
		reason domain.Code
		hold   bool
	}{
		{"complete", swarm.TaskStateComplete, "", domain.Succeeded, "", false},
		{"failed", swarm.TaskStateFailed, "", domain.Failed, domain.TaskFailed, false},
		{"rejected", swarm.TaskStateRejected, "", domain.Failed, domain.TaskRejected, false},
		{"rejected during a paused update", swarm.TaskStateRejected, swarm.UpdateStatePaused,
			domain.Failed, domain.TaskRejected, false},
		{"shutdown", swarm.TaskStateShutdown, "", domain.Interrupted, domain.TaskShutdown, false},
		{"orphaned", swarm.TaskStateOrphaned, "", domain.Unknown, domain.TaskUncertain, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newFixture(t)
			svc := service(0)
			job := f.start(svc)
			run, updated := f.launch(job, svc, nil)
			if tc.update != "" {
				updated.UpdateStatus = &swarm.UpdateStatus{State: tc.update}
			}
			task := taskFor(updated, "new task", f.now.Add(time.Second), tc.state)
			f.now = f.now.Add(3 * time.Second)
			f.expectObservation(updated, []swarm.Node{readyNode("node")}, task)
			require.NoError(t, f.engine.Poll(f.ctx))
			final, err := f.store.Run(f.ctx, run.ID)
			require.NoError(t, err)
			assert.Equal(t, tc.status, final.Status)
			assert.Equal(t, tc.reason, value(final.Reason))
			assert.Equal(t, tc.hold, final.HoldsSlot)
			tasks, err := f.store.RunTasks(f.ctx, run.ID)
			require.NoError(t, err)
			require.Len(t, tasks, 1)
			assert.Equal(t, "linux", tasks[0].NodeOS)
			assert.Equal(t, string(tc.state), tasks[0].State)
			if tc.state == swarm.TaskStateRejected {
				assert.Equal(t, domain.CollectionNotStarted, final.CollectionStatus)
				assert.Equal(t, domain.CollectionNotStarted, tasks[0].CollectionStatus)
			}
		})
	}
}

func TestCorrelationAndReplacement(t *testing.T) {
	f := newFixture(t)
	svc := service(0)
	job := f.start(svc)
	run, updated := f.launch(job, svc, nil)
	f.now = f.now.Add(10 * time.Second)
	first := taskFor(updated, "first", f.now.Add(-3*time.Second), swarm.TaskStateRunning)
	old := taskFor(updated, "pre-window", run.CreatedAt.Add(-time.Second), swarm.TaskStateComplete)
	old.Spec.ForceUpdate = updated.Spec.TaskTemplate.ForceUpdate
	first.Status.ContainerStatus = &swarm.ContainerStatus{ContainerID: "container"}
	node := []swarm.Node{readyNode("node")}
	f.expectObservation(updated, node, first, old)
	require.NoError(t, f.engine.Poll(f.ctx))
	active, err := f.store.Run(f.ctx, run.ID)
	require.NoError(t, err)
	assert.Equal(t, domain.Executing, active.Status)
	assert.Equal(t, domain.Running, active.Stage)

	first.Status.State = swarm.TaskStateFailed
	replacement := taskFor(updated, "replacement", f.now.Add(-time.Second), swarm.TaskStatePending)
	replacement.NodeID = ""
	f.expectObservation(updated, node, old, first, replacement)
	require.NoError(t, f.engine.Poll(f.ctx))
	active, err = f.store.Run(f.ctx, run.ID)
	require.NoError(t, err)
	assert.True(t, active.HoldsSlot)

	replacement.NodeID, replacement.Status.State = "node", swarm.TaskStateComplete
	f.expectObservation(updated, node, replacement, first, old)
	require.NoError(t, f.engine.Poll(f.ctx))
	final, err := f.store.Run(f.ctx, run.ID)
	require.NoError(t, err)
	assert.Equal(t, domain.Succeeded, final.Status)
	assert.False(t, final.HoldsSlot)
	tasks, err := f.store.RunTasks(f.ctx, run.ID)
	require.NoError(t, err)
	require.Len(t, tasks, 2)
	assert.ElementsMatch(t, []string{"first", "replacement"}, []string{tasks[0].ID, tasks[1].ID})
	assert.NotNil(t, tasks[0].StartedAt)
}

func TestUnknownReleaseRequiresProof(t *testing.T) {
	for _, tc := range []struct {
		name     string
		bump     bool
		nodeDown bool
		active   bool
		release  bool
	}{
		{"same version with no tasks", false, false, false, false},
		{"metadata version bump with zero replicas", true, false, false, true},
		{"version bump with active task", true, false, true, false},
		{"version bump with unreachable worker", true, true, false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newFixture(t)
			svc := service(0)
			job := f.start(svc)
			run, _ := f.launch(job, svc, context.DeadlineExceeded)
			if tc.bump {
				svc.Version.Index++
			}
			var tasks []swarm.Task
			var nodes []swarm.Node
			if tc.active || tc.nodeDown {
				state := swarm.TaskStateComplete
				if tc.active {
					state = swarm.TaskStateRunning
				}
				tasks = append(tasks, taskFor(svc, "old", f.now.Add(-time.Hour), state))
				node := readyNode("node")
				if tc.nodeDown {
					node.Status.State = swarm.NodeStateDown
				}
				nodes = append(nodes, node)
			}
			f.expectObservation(svc, nodes, tasks...)
			require.NoError(t, f.engine.Poll(f.ctx))
			saved, err := f.store.Run(f.ctx, run.ID)
			require.NoError(t, err)
			assert.Equal(t, domain.Unknown, saved.Status)
			assert.Equal(t, !tc.release, saved.HoldsSlot)
			assert.Equal(t, uint64(1), f.engine.UnknownCount())
			if tc.release {
				assert.Equal(t, domain.ResolvedAutomatically, value(saved.Reason))
			}
		})
	}
}

func TestResolveRunIdempotencyAndServiceProof(t *testing.T) {
	for _, tc := range []struct {
		name    string
		bump    bool
		deleted bool
		allow   bool
		actor   *string
	}{
		{"same version at zero replicas", false, false, false, new("operator")},
		{"metadata bump at zero replicas", true, false, true, nil},
		{"confirmed deletion", false, true, true, new("operator")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newFixture(t)
			svc := service(0)
			job := f.start(svc)
			run, _ := f.launch(job, svc, context.DeadlineExceeded)
			if tc.bump {
				svc.Version.Index++
			}
			if tc.deleted {
				missing := errdefs.NotFound(errors.New("service deleted"))
				gomock.InOrder(
					f.docker.EXPECT().InspectService(f.ctx, svc.ID).Return(swarm.Service{}, missing),
					f.docker.EXPECT().ListTasks(f.ctx, svc.ID).Return(nil, nil),
					f.docker.EXPECT().InspectService(f.ctx, svc.ID).Return(swarm.Service{}, missing),
				)
			} else {
				f.expectObservation(svc, nil)
			}
			req := ResolveRunRequest{RunID: run.ID, Actor: value(tc.actor), Reason: "verified", IdempotencyKey: "resolve"}
			resolved, err := f.engine.ResolveRun(f.ctx, req)
			replay, replayErr := f.engine.ResolveRun(f.ctx, req)
			if !tc.allow {
				require.ErrorIs(t, err, domain.ErrConflict)
				require.ErrorIs(t, replayErr, domain.ErrConflict)
				saved, lookupErr := f.store.Run(f.ctx, run.ID)
				require.NoError(t, lookupErr)
				assert.True(t, saved.HoldsSlot)
				return
			}
			require.NoError(t, err)
			require.NoError(t, replayErr)
			assert.Equal(t, resolved, replay)
			assert.Equal(t, domain.Unknown, resolved.Status)
			assert.False(t, resolved.HoldsSlot)
			audit, err := f.store.AuditByKey(f.ctx, req.IdempotencyKey)
			require.NoError(t, err)
			assert.Equal(t, tc.actor, audit.Actor)
			assert.Equal(t, req.RunID, value(audit.ResultID))
			assert.Equal(t, req.Reason, value(audit.Reason))
			req.Reason = "changed"
			_, err = f.engine.ResolveRun(f.ctx, req)
			require.ErrorIs(t, err, domain.ErrConflict)
		})
	}
}

func TestResolveRunRejectsBlankReason(t *testing.T) {
	for _, tc := range []struct {
		name   string
		reason string
	}{
		{name: "empty"},
		{name: "whitespace", reason: " \t\n"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newFixture(t)
			svc := service(0)
			job := f.start(svc)
			run, _ := f.launch(job, svc, context.DeadlineExceeded)

			_, err := f.engine.ResolveRun(f.ctx, ResolveRunRequest{
				RunID: run.ID, Actor: "operator", Reason: tc.reason, IdempotencyKey: "resolve",
			})
			var rejection *domain.OperationError
			require.ErrorAs(t, err, &rejection)
			assert.ErrorIs(t, rejection, domain.ErrUnprocessable)
			assert.Equal(t, domain.InvalidRequest, rejection.Code)
			saved, err := f.store.Run(f.ctx, run.ID)
			require.NoError(t, err)
			assert.True(t, saved.HoldsSlot)
		})
	}
}

func TestRecoveryRunsWithoutSchedule(t *testing.T) {
	for _, tc := range []struct {
		name      string
		stage     domain.Stage
		want      domain.Status
		wantStage domain.Stage
	}{
		{"preparing", domain.Preparing, domain.Failed, domain.Prepare},
		{"dispatching", domain.Dispatching, domain.Succeeded, domain.Finished},
		{"dispatched", domain.Dispatched, domain.Succeeded, domain.Finished},
		{"running", domain.Running, domain.Succeeded, domain.Finished},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newFixture(t)
			svc := service(0)
			job := f.start(svc)
			run := newRun(job, svc.ID, domain.Manual, f.now)
			require.NoError(t, f.store.InsertRun(f.ctx, run))
			if tc.stage != domain.Preparing {
				spec, err := f.engine.recordIntent(f.ctx, &run, svc, nil, "")
				require.NoError(t, err)
				run.Stage = tc.stage
				require.NoError(t, f.store.SaveRun(f.ctx, run))
				svc.Spec = spec
				svc.Version.Index++
			}
			delete(svc.Spec.Labels, "org.swarm-deploy.cron.schedule")
			f.engine = f.freshEngine()
			f.expectStartup(svc)
			if tc.stage != domain.Preparing {
				task := taskFor(svc, "survived", f.now.Add(time.Second), swarm.TaskStateComplete)
				f.now = f.now.Add(2 * time.Second)
				f.expectObservation(svc, []swarm.Node{readyNode("node")}, task)
			}
			require.NoError(t, f.engine.Start(f.ctx))
			final, err := f.store.Run(f.ctx, run.ID)
			require.NoError(t, err)
			assert.Equal(t, tc.want, final.Status)
			assert.Equal(t, tc.wantStage, final.Stage)
			assert.False(t, final.HoldsSlot)
			if tc.stage == domain.Preparing {
				assert.Equal(t, domain.InterruptedBeforeWrite, value(final.Reason))
			}
		})
	}
}

func TestAmbiguousTaskIsNeverAttributed(t *testing.T) {
	for _, tc := range []struct {
		name string
		edit func(*swarm.Task)
	}{
		{"foreign service", func(task *swarm.Task) { task.ServiceID = "another" }},
		{"wrong slot", func(task *swarm.Task) { task.Slot = 2 }},
		{"wrong generation", func(task *swarm.Task) { task.Spec.ForceUpdate-- }},
		{"different template", func(task *swarm.Task) {
			task.Spec.ContainerSpec = &swarm.ContainerSpec{Image: "other:1"}
		}},
		{"created before dispatch", func(task *swarm.Task) { task.CreatedAt = task.CreatedAt.Add(-time.Hour) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newFixture(t)
			svc := service(0)
			job := f.start(svc)
			run, updated := f.launch(job, svc, nil)
			task := taskFor(updated, "unconfirmed", f.now.Add(time.Second), swarm.TaskStateRunning)
			tc.edit(&task)
			f.expectObservation(updated, []swarm.Node{readyNode("node")}, task)
			require.NoError(t, f.engine.Poll(f.ctx))
			saved, err := f.store.Holder(f.ctx, job.ID)
			require.NoError(t, err)
			assert.Equal(t, domain.Unknown, saved.Status)
			tasks, err := f.store.RunTasks(f.ctx, run.ID)
			require.NoError(t, err)
			assert.Empty(t, tasks)
		})
	}
}
