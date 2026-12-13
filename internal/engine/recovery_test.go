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
	"github.com/swarm-deploy/cron-controller/internal/storage"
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
					f.docker.EXPECT().InspectService(gomock.Any(), svc.ID).Return(swarm.Service{}, missing),
					f.docker.EXPECT().ListTasks(gomock.Any(), svc.ID).Return(nil, nil),
					f.docker.EXPECT().InspectService(gomock.Any(), svc.ID).Return(swarm.Service{}, missing),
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

func TestResolveRunAllowsLostHistoryAfterVerification(t *testing.T) {
	t.Run("deleted and recreated service", func(t *testing.T) {
		f := newFixture(t)
		svc := service(0)
		job := f.start(svc)
		run, updated := f.launch(job, svc, nil)
		running := taskFor(updated, "lost-task", f.now.Add(time.Second), swarm.TaskStateRunning)
		f.now = f.now.Add(3 * time.Second)
		f.expectObservation(updated, []swarm.Node{readyNode("node")}, running)
		require.NoError(t, f.engine.Poll(f.ctx))

		recreated := service(0)
		recreated.ID = "service-recreated"
		recreated.Version.Index = 1
		f.docker.EXPECT().ListServices(gomock.Any()).Return([]swarm.Service{recreated}, nil)
		require.NoError(t, f.engine.Discover(f.ctx))

		missing := errdefs.NotFound(errors.New("deleted"))
		f.docker.EXPECT().InspectService(gomock.Any(), updated.ID).Return(swarm.Service{}, missing)
		f.now = f.now.Add(time.Minute)
		require.NoError(t, f.engine.Poll(f.ctx))
		uncertain, err := f.store.Run(f.ctx, run.ID)
		require.NoError(t, err)
		assert.Equal(t, domain.Unknown, uncertain.Status)
		assert.True(t, uncertain.HoldsSlot)

		expectManualCheck := func() {
			gomock.InOrder(
				f.docker.EXPECT().InspectService(gomock.Any(), updated.ID).Return(swarm.Service{}, missing),
				f.docker.EXPECT().ListTasks(gomock.Any(), updated.ID).Return(nil, nil),
				f.docker.EXPECT().InspectNode(gomock.Any(), "node").Return(readyNode("node"), nil),
				f.docker.EXPECT().InspectService(gomock.Any(), updated.ID).Return(swarm.Service{}, missing),
			)
			f.expectObservation(recreated, nil)
		}
		expectManualCheck()
		tasks, err := f.store.RunTasks(f.ctx, run.ID)
		require.NoError(t, err)
		preview := f.engine.PreviewResolution(f.ctx, uncertain, tasks)
		require.True(t, preview.CanResolve)
		assert.True(t, preview.ServiceRemoved)

		expectManualCheck()
		resolved, err := f.engine.ResolveRun(f.ctx, ResolveRunRequest{
			RunID: run.ID, ServiceID: updated.ID, ServiceRemoved: true,
			Actor: "operator", Reason: "verified task finished", IdempotencyKey: "resolve-recreated",
		})
		require.NoError(t, err)
		assert.Equal(t, domain.Unknown, resolved.Status)
		assert.Equal(t, domain.Resolved, value(resolved.Reason))
		assert.False(t, resolved.HoldsSlot)

		refreshed, err := f.store.Job(f.ctx, job.ID)
		require.NoError(t, err)
		f.now = refreshed.NextDueAt.Time
		f.expectObservation(recreated, nil)
		f.docker.EXPECT().UpdateService(gomock.Any(), recreated.ID, recreated.Version, gomock.Any()).Return(nil)
		require.NoError(t, f.engine.Poll(f.ctx))
		next, err := f.store.RunForDue(f.ctx, job.ID, *refreshed.NextDueAt)
		require.NoError(t, err)
		assert.Equal(t, domain.Pending, next.Status)
	})

	t.Run("parked zero-replica service with version bump", func(t *testing.T) {
		f := newFixture(t)
		svc := service(0)
		job := f.start(svc)
		run, updated := f.launch(job, svc, nil)
		running := taskFor(updated, "parked-lost", f.now.Add(time.Second), swarm.TaskStateRunning)
		f.now = f.now.Add(3 * time.Second)
		f.expectObservation(updated, []swarm.Node{readyNode("node")}, running)
		require.NoError(t, f.engine.Poll(f.ctx))

		parked := updated
		parked.Spec.Mode.Replicated.Replicas = new(uint64(0))
		parked.Version.Index++
		expectParked := func(node swarm.Node) {
			gomock.InOrder(
				f.docker.EXPECT().InspectService(gomock.Any(), parked.ID).Return(parked, nil),
				f.docker.EXPECT().ListTasks(gomock.Any(), parked.ID).Return(nil, nil),
				f.docker.EXPECT().InspectNode(gomock.Any(), "node").Return(node, nil),
				f.docker.EXPECT().InspectService(gomock.Any(), parked.ID).Return(parked, nil),
			)
		}
		// Auto-reconcile keeps slot locked when saved task vanished before reaching terminal state.
		expectParked(readyNode("node"))
		require.NoError(t, f.engine.Poll(f.ctx))
		held, err := f.store.Run(f.ctx, run.ID)
		require.NoError(t, err)
		assert.Equal(t, domain.Unknown, held.Status)
		assert.True(t, held.HoldsSlot)

		// Unreachable node with possibly running container must reject manual release.
		down := readyNode("node")
		down.Status.State = swarm.NodeStateDown
		expectParked(down)
		_, err = f.engine.ResolveRun(f.ctx, ResolveRunRequest{
			RunID: run.ID, ServiceID: parked.ID, ServiceVersion: &parked.Version.Index,
			Actor: "operator", Reason: "check", IdempotencyKey: "resolve-down",
		})
		require.ErrorIs(t, err, domain.ErrConflict)

		// Ready node + parked zero replicas + newer service version allows manual release.
		expectParked(readyNode("node"))
		resolved, err := f.engine.ResolveRun(f.ctx, ResolveRunRequest{
			RunID: run.ID, ServiceID: parked.ID, ServiceVersion: &parked.Version.Index,
			Actor: "operator", Reason: "verified parked", IdempotencyKey: "resolve-parked",
		})
		require.NoError(t, err)
		assert.False(t, resolved.HoldsSlot)
	})
}

func TestPreviousGenerationExitedTaskOnUnreachableNodeDoesNotBlock(t *testing.T) {
	for _, tc := range []struct {
		name  string
		edit  func(*swarm.Task)
		allow bool
	}{
		{"previous complete on down node", nil, true},
		{"previous shutdown on down node", func(task *swarm.Task) {
			task.DesiredState = swarm.TaskStateShutdown
			task.Status.State = swarm.TaskStateShutdown
		}, false},
		{"previous complete with nonzero exit on down node", func(task *swarm.Task) {
			task.Status.ContainerStatus = &swarm.ContainerStatus{ContainerID: "c1", ExitCode: 1}
		}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newFixture(t)
			svc := service(0)
			job := f.start(svc)
			run, updated := f.launch(job, svc, nil)
			oldTask := taskFor(svc, "old-gen", f.now.Add(-time.Hour), swarm.TaskStateComplete)
			oldTask.NodeID = "down-node"
			if tc.edit != nil {
				tc.edit(&oldTask)
			}
			currTask := taskFor(updated, "curr-gen", f.now.Add(time.Second), swarm.TaskStateComplete)
			currTask.NodeID = "ready-node"
			down := readyNode("down-node")
			down.Status.State = swarm.NodeStateDown
			f.now = f.now.Add(3 * time.Second)
			f.expectObservation(updated, []swarm.Node{down, readyNode("ready-node")}, oldTask, currTask)
			require.NoError(t, f.engine.Poll(f.ctx))

			saved, err := f.store.Run(f.ctx, run.ID)
			require.NoError(t, err)
			if tc.allow {
				assert.Equal(t, domain.Succeeded, saved.Status)
				assert.False(t, saved.HoldsSlot)
				assert.Equal(t, f.now, f.engine.LastReconcile())
			} else {
				assert.Equal(t, domain.Unknown, saved.Status)
				assert.True(t, saved.HoldsSlot)
			}

			// Verify identical safety checks during launch preparation.
			prepSvc := service(1)
			prepSvc.Spec.TaskTemplate.ForceUpdate++
			prepJob := newFixture(t)
			started := prepJob.start(prepSvc)
			prepJob.docker.EXPECT().InspectService(prepJob.ctx, prepSvc.ID).Return(prepSvc, nil)
			prepCurr := taskFor(prepSvc, "prep-curr", prepJob.now.Add(-time.Minute), swarm.TaskStateComplete)
			prepCurr.NodeID = "ready-node"
			prepJob.expectObservation(prepSvc, []swarm.Node{down, readyNode("ready-node")}, oldTask, prepCurr)
			if tc.allow {
				prepJob.docker.EXPECT().UpdateService(prepJob.ctx, prepSvc.ID, prepSvc.Version, gomock.Any()).Return(nil)
			}
			prepared, err := prepJob.engine.StartRun(prepJob.ctx, request(started, prepSvc, "prep"))
			require.NoError(t, err)
			if tc.allow {
				assert.Equal(t, domain.Pending, prepared.Status)
			} else {
				assert.Equal(t, domain.Failed, prepared.Status)
				assert.Equal(t, domain.UnsafeIdle, value(prepared.Reason))
			}
		})
	}
}

func TestClockSkewTaskCorrelation(t *testing.T) {
	f := newFixture(t)
	svc := service(0)
	job := f.start(svc)
	run, updated := f.launch(job, svc, nil)
	intentEvent, err := f.store.RunAudit(f.ctx, run.ID, dispatchEvent)
	require.NoError(t, err)

	// 100ms clock skew before dispatch_intent still correlates safely.
	skewed := taskFor(updated, "skewed", intentEvent.CreatedAt.Add(-100*time.Millisecond), swarm.TaskStateComplete)
	f.expectObservation(updated, []swarm.Node{readyNode("node")}, skewed)
	require.NoError(t, f.engine.Poll(f.ctx))
	saved, err := f.store.Run(f.ctx, run.ID)
	require.NoError(t, err)
	assert.Equal(t, domain.Succeeded, saved.Status)
	tasks, err := f.store.RunTasks(f.ctx, run.ID)
	require.NoError(t, err)
	require.Len(t, tasks, 1)
	assert.Equal(t, "skewed", tasks[0].ID)

	// Task created 1s before dispatch_intent (outside tolerance) must remain unattributed.
	f2 := newFixture(t)
	job2 := f2.start(svc)
	run2, updated2 := f2.launch(job2, svc, nil)
	old := taskFor(updated2, "too-old", run2.CreatedAt.Add(-time.Second), swarm.TaskStateComplete)
	f2.expectObservation(updated2, []swarm.Node{readyNode("node")}, old)
	require.NoError(t, f2.engine.Poll(f2.ctx))
	still, err := f2.store.Run(f2.ctx, run2.ID)
	require.NoError(t, err)
	assert.Equal(t, domain.Unknown, still.Status)
	empty, err := f2.store.RunTasks(f2.ctx, run2.ID)
	require.NoError(t, err)
	assert.Empty(t, empty)
	_ = storage.ErrNotFound
}
