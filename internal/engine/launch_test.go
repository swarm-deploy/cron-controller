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
	for _, tc := range []struct {
		first, second string
		parallel      bool
	}{
		{"start", "resolve", false},
		{"resolve", "start", false},
		{"start", "stale", false},
		{"start", "other", true},
	} {
		t.Run(tc.first+" then "+tc.second, func(t *testing.T) {
			f := newFixture(t)
			a, b := service(0), service(0)
			a.ID, a.Spec.Name = "svc-a", "job-a"
			b.ID, b.Spec.Name = "svc-b", "job-b"
			f.expectStartup(a, b)
			require.NoError(t, f.engine.Start(f.ctx))
			jobs, err := f.store.Jobs(f.ctx)
			require.NoError(t, err)
			require.Len(t, jobs, 2)
			jobA, jobB := jobs[0], jobs[1] // Jobs sorts by service name.

			unknown := newRun(jobB, b.ID, domain.Manual, f.now)
			if tc.first == "resolve" || tc.second == "resolve" {
				unknown.Status = domain.Unknown
				unknown.ServiceVersionBefore = new(b.Version.Index)
				require.NoError(t, f.store.InsertRun(f.ctx, unknown))
				b.Version.Index++
			}

			call := func(op string) (domain.Run, error) {
				switch op {
				case "resolve":
					return f.engine.ResolveRun(f.ctx, ResolveRunRequest{
						RunID: unknown.ID, ServiceID: b.ID, ServiceVersion: &b.Version.Index,
						Actor: "op", Reason: "verified", IdempotencyKey: "shared-key",
					})
				case "stale":
					req := request(jobB, b, "shared-key")
					req.ServiceVersion--
					return f.engine.StartRun(f.ctx, req)
				case "other":
					return f.engine.StartRun(f.ctx, request(jobB, b, "other-key"))
				default:
					return f.engine.StartRun(f.ctx, request(jobA, a, "shared-key"))
				}
			}

			entered, release := make(chan struct{}), make(chan struct{})
			pause := func(svc swarm.Service) {
				f.docker.EXPECT().InspectService(gomock.Any(), svc.ID).DoAndReturn(
					func(context.Context, string) (swarm.Service, error) {
						close(entered)
						<-release
						return svc, nil
					})
			}
			expectUpdate := func(svc swarm.Service) {
				f.expectObservation(svc, nil)
				f.docker.EXPECT().UpdateService(gomock.Any(), svc.ID, svc.Version, gomock.Any()).Return(nil)
			}
			if tc.first == "resolve" {
				pause(b)
				f.docker.EXPECT().ListTasks(gomock.Any(), b.ID).Return(nil, nil)
				f.docker.EXPECT().InspectService(gomock.Any(), b.ID).Return(b, nil)
			} else {
				pause(a)
				expectUpdate(a)
			}
			if tc.parallel {
				f.docker.EXPECT().InspectService(gomock.Any(), b.ID).Return(b, nil)
				expectUpdate(b)
			}

			type result struct {
				run domain.Run
				err error
			}
			async := func(op string) <-chan result {
				ch := make(chan result, 1)
				go func() {
					run, err := call(op)
					ch <- result{run, err}
				}()
				return ch
			}

			first := async(tc.first)
			select {
			case <-entered:
			case <-time.After(5 * time.Second):
				close(release)
				t.Fatal("first operation did not reach service inspection")
			}
			second := async(tc.second)
			if tc.parallel {
				select {
				case r := <-second:
					close(release)
					require.NoError(t, r.err)
				case <-time.After(5 * time.Second):
					close(release)
					t.Fatal("independent job blocked")
				}
			} else {
				close(release)
				var opErr *domain.OperationError
				require.ErrorAs(t, (<-second).err, &opErr)
				require.Equal(t, domain.IdempotencyConflict, opErr.Code)
			}
			accepted := <-first
			require.NoError(t, accepted.err)
			if tc.first == "resolve" {
				require.False(t, accepted.run.HoldsSlot)
				_, err := f.store.RunByKey(f.ctx, "shared-key")
				require.ErrorIs(t, err, storage.ErrNotFound)
			} else {
				require.Equal(t, domain.Pending, accepted.run.Status)
			}
			if tc.second == "resolve" {
				saved, err := f.store.Run(f.ctx, unknown.ID)
				require.NoError(t, err)
				require.True(t, saved.HoldsSlot)
			}
			replay, err := call(tc.first)
			require.NoError(t, err)
			require.Equal(t, accepted.run.ID, replay.ID)
		})
	}
}
