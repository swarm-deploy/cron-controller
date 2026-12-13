package engine

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/docker/docker/api/types/swarm"
	"github.com/docker/docker/errdefs"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"github.com/swarm-deploy/cron-controller/internal/domain"
	"github.com/swarm-deploy/cron-controller/internal/storage"
	"github.com/swarm-deploy/cron-controller/internal/validator"
)

func TestDispatchCheckpointsAndReplay(t *testing.T) {
	for _, tc := range []struct {
		name      string
		dockerErr error
		stage     domain.Stage
		status    domain.Status
		reason    domain.Code
		hold      bool
	}{
		{"accepted", nil, domain.Dispatched, domain.Pending, "", true},
		{"conflict", errdefs.Conflict(errors.New("outdated")), domain.Dispatch, domain.Failed, domain.DispatchRejected, false},
		{"invalid spec", errdefs.InvalidParameter(errors.New("invalid")), domain.Dispatch, domain.Failed, domain.DispatchRejected, false},
		{"lost response", context.DeadlineExceeded, domain.Dispatching, domain.Unknown, domain.DispatchUncertain, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newFixture(t)
			svc := service(0)
			job := f.start(svc)
			req := request(job, svc, "idempotency")
			f.docker.EXPECT().InspectService(f.ctx, svc.ID).Return(svc, nil)
			f.expectObservation(svc, nil)
			f.docker.EXPECT().UpdateService(f.ctx, svc.ID, svc.Version, gomock.Any()).
				DoAndReturn(func(_ context.Context, _ string, _ swarm.Version, spec swarm.ServiceSpec) error {
					holder, err := f.store.Holder(f.ctx, job.ID)
					require.NoError(t, err)
					assert.Equal(t, domain.Dispatching, holder.Stage)
					assert.Equal(t, svc.Version.Index, value(holder.ServiceVersionBefore))
					assert.Equal(t, svc.Spec.TaskTemplate.ForceUpdate+1, value(holder.ExpectedForceUpdate))
					assert.NotContains(t, value(holder.SpecSummaryJSON), "secret-value")
					intent, err := f.store.RunAudit(f.ctx, holder.ID, dispatchEvent)
					require.NoError(t, err)
					assert.NotContains(t, value(intent.PayloadJSON), "secret-value")
					want := service(1).Spec
					want.TaskTemplate.ForceUpdate++
					assert.Equal(t, want, spec)
					return tc.dockerErr
				})
			run, err := f.engine.StartRun(f.ctx, req)
			require.NoError(t, err)
			assert.Equal(t, tc.stage, run.Stage)
			assert.Equal(t, tc.status, run.Status)
			assert.Equal(t, tc.reason, value(run.Reason))
			assert.Equal(t, tc.hold, run.HoldsSlot)
			assert.Equal(t, tc.status == domain.Unknown, f.engine.UnknownCount() == 1)
			assert.Equal(t, tc.dockerErr == nil, run.StartedAt != nil)

			// Later state changes must not rewrite the original operator response.
			changed := run
			changed.Status = domain.Interrupted
			require.NoError(t, f.store.SaveRun(f.ctx, changed))
			replay, err := f.engine.StartRun(f.ctx, req)
			require.NoError(t, err)
			assert.Equal(t, run, replay)
			req.ServiceVersion++
			_, err = f.engine.StartRun(f.ctx, req)
			require.ErrorIs(t, err, domain.ErrConflict)
		})
	}
}

func TestStartRejectionsAndSlotConcurrency(t *testing.T) {
	t.Run("incompatible before reservation stays visible", func(t *testing.T) {
		f := newFixture(t)
		svc := service(0)
		svc.Spec.Labels[validator.ScheduleLabel] = ""
		job := f.start(svc)
		assert.Equal(t, domain.InvalidSchedule, value(job.SpecError))
		assert.True(t, job.Active)
		assert.Nil(t, job.NextDueAt)
		f.docker.EXPECT().InspectService(f.ctx, svc.ID).Return(svc, nil)
		req := request(job, svc, "invalid")
		for range 2 {
			_, err := f.engine.StartRun(f.ctx, req)
			require.ErrorIs(t, err, domain.ErrUnprocessable)
		}
		audit, err := f.store.AuditByKey(f.ctx, req.IdempotencyKey)
		require.NoError(t, err)
		assert.Equal(t, string(domain.InvalidSchedule), value(audit.Reason))
		_, err = f.store.RunByKey(f.ctx, req.IdempotencyKey)
		require.True(t, isMissing(err))
	})
	t.Run("one update for simultaneous launches", func(t *testing.T) {
		f := newFixture(t)
		svc := service(0)
		job := f.start(svc)
		f.docker.EXPECT().InspectService(f.ctx, svc.ID).Return(svc, nil)
		f.docker.EXPECT().InspectService(gomock.Any(), svc.ID).Return(svc, nil).Times(3)
		f.docker.EXPECT().ListTasks(gomock.Any(), svc.ID).Return(nil, nil)
		f.docker.EXPECT().UpdateService(f.ctx, svc.ID, svc.Version, gomock.Any()).Return(nil)
		type result struct {
			run domain.Run
			err error
		}
		results := make(chan result, 2)
		var wg sync.WaitGroup
		for _, key := range []string{"first", "second"} {
			wg.Go(func() {
				run, err := f.engine.StartRun(f.ctx, request(job, svc, key))
				results <- result{run, err}
			})
		}
		wg.Wait()
		close(results)
		holder, err := f.store.Holder(f.ctx, job.ID)
		require.NoError(t, err)
		var blocked int
		for result := range results {
			if result.err == nil {
				assert.Equal(t, holder.ID, result.run.ID)
				continue
			}
			var operationErr *domain.OperationError
			require.ErrorAs(t, result.err, &operationErr)
			assert.Equal(t, domain.PreviousActive, operationErr.Code)
			assert.Equal(t, holder.ID, operationErr.BlockingRunID)
			blocked++
		}
		assert.Equal(t, 1, blocked)
	})
}

func TestSafeIdlePreparation(t *testing.T) {
	for _, tc := range []struct {
		name    string
		edit    func(*swarm.Service, *[]swarm.Task, *swarm.Node)
		allowed bool
	}{
		{"one terminal current task", nil, true},
		{"missing latest task", func(_ *swarm.Service, tasks *[]swarm.Task, _ *swarm.Node) { *tasks = nil }, false},
		{"active task", func(_ *swarm.Service, tasks *[]swarm.Task, _ *swarm.Node) {
			(*tasks)[0].Status.State = swarm.TaskStateRunning
		}, false},
		{"old generation", func(_ *swarm.Service, tasks *[]swarm.Task, _ *swarm.Node) {
			(*tasks)[0].Spec.ForceUpdate--
		}, false},
		{"wrong template", func(_ *swarm.Service, tasks *[]swarm.Task, _ *swarm.Node) {
			(*tasks)[0].Spec.ContainerSpec = &swarm.ContainerSpec{Image: "different"}
		}, false},
		{"unreachable node", func(_ *swarm.Service, _ *[]swarm.Task, node *swarm.Node) {
			node.Status.State = swarm.NodeStateDown
		}, false},
		{"rollback in progress", func(svc *swarm.Service, _ *[]swarm.Task, _ *swarm.Node) {
			svc.UpdateStatus = &swarm.UpdateStatus{State: swarm.UpdateStateRollbackStarted}
		}, false},
		{"pending replacement", func(svc *swarm.Service, tasks *[]swarm.Task, _ *swarm.Node) {
			*tasks = append(*tasks, taskFor(*svc, "replacement", (*tasks)[0].CreatedAt.Add(time.Second), swarm.TaskStatePending))
		}, false},
		{"task removal", func(_ *swarm.Service, tasks *[]swarm.Task, _ *swarm.Node) {
			(*tasks)[0].Status.State = swarm.TaskStateRemove
		}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newFixture(t)
			svc := service(1)
			node := readyNode("node")
			tasks := []swarm.Task{taskFor(svc, "previous", f.now.Add(-time.Hour), swarm.TaskStateComplete)}
			if tc.edit != nil {
				tc.edit(&svc, &tasks, &node)
			}
			job := f.start(svc)
			f.docker.EXPECT().InspectService(f.ctx, svc.ID).Return(svc, nil)
			var nodes []swarm.Node
			if len(tasks) > 0 {
				nodes = append(nodes, node)
			}
			f.expectObservation(svc, nodes, tasks...)
			if tc.allowed {
				f.docker.EXPECT().UpdateService(f.ctx, svc.ID, svc.Version, gomock.Any()).Return(nil)
			}
			run, err := f.engine.StartRun(f.ctx, request(job, svc, "idle"))
			require.NoError(t, err)
			if tc.allowed {
				assert.Equal(t, domain.Dispatched, run.Stage)
				assert.Equal(t, "previous", value(run.PreviousTaskID))
				return
			}
			assert.Equal(t, domain.Prepare, run.Stage)
			assert.Equal(t, domain.Failed, run.Status)
			assert.Equal(t, domain.UnsafeIdle, value(run.Reason))
			assert.False(t, run.HoldsSlot)
		})
	}
}

func TestIdempotencyKeySerializedAcrossJobsAndOperations(t *testing.T) {
	setupTwoJobs := func(t *testing.T, withUnknownB bool) (*fixture, swarm.Service, swarm.Service, domain.Job, domain.Job, domain.Run) {
		t.Helper()
		f := newFixture(t)
		svcA := service(0)
		svcA.ID, svcA.Spec.Name = "svc-a", "job-a"
		svcB := service(0)
		svcB.ID, svcB.Spec.Name = "svc-b", "job-b"
		f.expectStartup(svcA, svcB)
		require.NoError(t, f.engine.Start(f.ctx))

		jobs, err := f.store.Jobs(f.ctx)
		require.NoError(t, err)
		var jobA, jobB domain.Job
		for _, job := range jobs {
			if job.ServiceName == "job-a" {
				jobA = job
			} else {
				jobB = job
			}
		}
		var unknownRun domain.Run
		if withUnknownB {
			unknownRun = newRun(jobB, svcB.ID, domain.Manual, f.now)
			unknownRun.Status = domain.Unknown
			unknownRun.ServiceVersionBefore = new(svcB.Version.Index)
			require.NoError(t, f.store.InsertRun(f.ctx, unknownRun))
			svcB.Version.Index++
		}
		return f, svcA, svcB, jobA, jobB, unknownRun
	}

	t.Run("StartRun(A, K) followed by concurrent ResolveRun(B, K)", func(t *testing.T) {
		f, svcA, svcB, jobA, _, unknownB := setupTwoJobs(t, true)
		enteredA := make(chan struct{})
		releaseA := make(chan struct{})

		f.docker.EXPECT().InspectService(gomock.Any(), svcA.ID).DoAndReturn(
			func(context.Context, string) (swarm.Service, error) {
				close(enteredA)
				<-releaseA
				return svcA, nil
			})
		f.expectObservation(svcA, nil)
		f.docker.EXPECT().UpdateService(gomock.Any(), svcA.ID, svcA.Version, gomock.Any()).Return(nil).Times(1)

		startCh := make(chan struct {
			run domain.Run
			err error
		}, 1)
		go func() {
			r, err := f.engine.StartRun(f.ctx, request(jobA, svcA, "shared-key"))
			startCh <- struct {
				run domain.Run
				err error
			}{r, err}
		}()

		<-enteredA
		resolveCh := make(chan error, 1)
		go func() {
			_, err := f.engine.ResolveRun(f.ctx, ResolveRunRequest{
				RunID: unknownB.ID, ServiceID: svcB.ID, ServiceVersion: &svcB.Version.Index,
				Actor: "op", Reason: "verified", IdempotencyKey: "shared-key",
			})
			resolveCh <- err
		}()
		close(releaseA)

		resA := <-startCh
		require.NoError(t, resA.err)
		assert.Equal(t, domain.Pending, resA.run.Status)

		resB := <-resolveCh
		var opErr *domain.OperationError
		require.ErrorAs(t, resB, &opErr)
		assert.Equal(t, domain.IdempotencyConflict, opErr.Code)

		kept, err := f.store.Run(f.ctx, unknownB.ID)
		require.NoError(t, err)
		assert.True(t, kept.HoldsSlot)

		replay, err := f.engine.StartRun(f.ctx, request(jobA, svcA, "shared-key"))
		require.NoError(t, err)
		assert.Equal(t, resA.run.ID, replay.ID)
	})

	t.Run("ResolveRun(B, K) followed by concurrent StartRun(A, K)", func(t *testing.T) {
		f, svcA, svcB, jobA, _, unknownB := setupTwoJobs(t, true)
		enteredB := make(chan struct{})
		releaseB := make(chan struct{})

		gomock.InOrder(
			f.docker.EXPECT().InspectService(gomock.Any(), svcB.ID).DoAndReturn(
				func(context.Context, string) (swarm.Service, error) {
					close(enteredB)
					<-releaseB
					return svcB, nil
				}),
			f.docker.EXPECT().ListTasks(gomock.Any(), svcB.ID).Return(nil, nil),
			f.docker.EXPECT().InspectService(gomock.Any(), svcB.ID).Return(svcB, nil),
		)

		resolveCh := make(chan struct {
			run domain.Run
			err error
		}, 1)
		go func() {
			r, err := f.engine.ResolveRun(f.ctx, ResolveRunRequest{
				RunID: unknownB.ID, ServiceID: svcB.ID, ServiceVersion: &svcB.Version.Index,
				Actor: "op", Reason: "verified", IdempotencyKey: "shared-key",
			})
			resolveCh <- struct {
				run domain.Run
				err error
			}{r, err}
		}()

		<-enteredB
		startCh := make(chan error, 1)
		go func() {
			_, err := f.engine.StartRun(f.ctx, request(jobA, svcA, "shared-key"))
			startCh <- err
		}()
		close(releaseB)

		resB := <-resolveCh
		require.NoError(t, resB.err)
		assert.False(t, resB.run.HoldsSlot)

		errA := <-startCh
		var opErr *domain.OperationError
		require.ErrorAs(t, errA, &opErr)
		assert.Equal(t, domain.IdempotencyConflict, opErr.Code)

		_, err := f.store.RunByKey(f.ctx, "shared-key")
		require.ErrorIs(t, err, storage.ErrNotFound)

		replay, err := f.engine.ResolveRun(f.ctx, ResolveRunRequest{
			RunID: unknownB.ID, ServiceID: svcB.ID, ServiceVersion: &svcB.Version.Index,
			Actor: "op", Reason: "verified", IdempotencyKey: "shared-key",
		})
		require.NoError(t, err)
		assert.Equal(t, resB.run.ID, replay.ID)
	})

	t.Run("StartRun(A, K) followed by concurrent rejected StartRun(B, K)", func(t *testing.T) {
		f, svcA, svcB, jobA, jobB, _ := setupTwoJobs(t, false)
		enteredA := make(chan struct{})
		releaseA := make(chan struct{})

		f.docker.EXPECT().InspectService(gomock.Any(), svcA.ID).DoAndReturn(
			func(context.Context, string) (swarm.Service, error) {
				close(enteredA)
				<-releaseA
				return svcA, nil
			})
		f.expectObservation(svcA, nil)
		f.docker.EXPECT().UpdateService(gomock.Any(), svcA.ID, svcA.Version, gomock.Any()).Return(nil).Times(1)

		startACh := make(chan domain.Run, 1)
		go func() {
			r, err := f.engine.StartRun(f.ctx, request(jobA, svcA, "shared-key"))
			assert.NoError(t, err)
			startACh <- r
		}()

		<-enteredA
		staleB := request(jobB, svcB, "shared-key")
		staleB.ServiceVersion-- // Would fail as stale_preview if it were allowed through before K settles.
		errBCh := make(chan error, 1)
		go func() {
			_, err := f.engine.StartRun(f.ctx, staleB)
			errBCh <- err
		}()
		close(releaseA)

		runA := <-startACh
		errB := <-errBCh
		var opErr *domain.OperationError
		require.ErrorAs(t, errB, &opErr)
		assert.Equal(t, domain.IdempotencyConflict, opErr.Code)

		replay, err := f.engine.StartRun(f.ctx, request(jobA, svcA, "shared-key"))
		require.NoError(t, err)
		assert.Equal(t, runA.ID, replay.ID)
	})

	t.Run("different keys across different jobs still run in parallel", func(t *testing.T) {
		f, svcA, svcB, jobA, jobB, _ := setupTwoJobs(t, false)
		enteredA := make(chan struct{})
		releaseA := make(chan struct{})
		dispatchedB := make(chan struct{})

		f.docker.EXPECT().InspectService(gomock.Any(), svcA.ID).DoAndReturn(
			func(context.Context, string) (swarm.Service, error) {
				close(enteredA)
				<-releaseA
				return svcA, nil
			})
		f.expectObservation(svcA, nil)
		f.docker.EXPECT().UpdateService(gomock.Any(), svcA.ID, svcA.Version, gomock.Any()).Return(nil)

		f.docker.EXPECT().InspectService(gomock.Any(), svcB.ID).Return(svcB, nil)
		f.expectObservation(svcB, nil)
		f.docker.EXPECT().UpdateService(gomock.Any(), svcB.ID, svcB.Version, gomock.Any()).DoAndReturn(
			func(context.Context, string, swarm.Version, swarm.ServiceSpec) error {
				close(dispatchedB)
				return nil
			})

		var wg sync.WaitGroup
		wg.Go(func() {
			_, err := f.engine.StartRun(f.ctx, request(jobA, svcA, "key-a"))
			assert.NoError(t, err)
		})
		<-enteredA
		wg.Go(func() {
			_, err := f.engine.StartRun(f.ctx, request(jobB, svcB, "key-b"))
			assert.NoError(t, err)
		})
		select {
		case <-dispatchedB:
		case <-time.After(5 * time.Second):
			close(releaseA)
			t.Fatal("job B with distinct key was blocked by job A")
		}
		close(releaseA)
		wg.Wait()
	})
}
