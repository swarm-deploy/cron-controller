package engine

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"sync"
	"testing"
	"time"

	"github.com/docker/docker/api/types/swarm"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"github.com/swarm-deploy/cron-controller/internal/domain"
	"github.com/swarm-deploy/cron-controller/internal/storage"
	"github.com/swarm-deploy/cron-controller/internal/validator"
)

func dailyAt0001() swarm.Service {
	svc := service(0)
	svc.Spec.Labels[validator.ScheduleLabel] = "1 0 * * *"
	return svc
}

func TestStartupFailClosed(t *testing.T) {
	for _, tc := range []struct {
		name, cluster string
		dockerErr     error
		listErr       error
	}{
		{name: "cluster mismatch", cluster: "another"},
		{name: "manager unavailable", dockerErr: context.DeadlineExceeded},
		{name: "empty cluster"},
		{name: "inventory unavailable", cluster: "cluster", listErr: context.DeadlineExceeded},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newFixture(t)
			svc := dailyAt0001()
			job := f.start(svc)
			f.engine = f.freshEngine()
			f.docker.EXPECT().SwarmClusterID(f.ctx).Return(tc.cluster, tc.dockerErr)
			if tc.listErr != nil {
				f.docker.EXPECT().ListServices(f.ctx).Return(nil, tc.listErr)
			}
			err := f.engine.Start(f.ctx)
			require.Error(t, err)
			if tc.cluster == "another" {
				require.ErrorIs(t, err, storage.ErrClusterMismatch)
			}
			assert.False(t, f.engine.Ready())
			_, err = f.engine.StartRun(f.ctx, request(job, svc, "blocked"))
			require.ErrorIs(t, err, domain.ErrNotReady)
			persisted, err := f.store.Job(f.ctx, job.ID)
			require.NoError(t, err)
			assert.Equal(t, job, persisted)
		})
	}
}

func TestInventoryChangesResetSchedule(t *testing.T) {
	for _, tc := range []struct {
		name   string
		edit   func(swarm.Service) []swarm.Service
		reason domain.Code
		active bool
		exists bool
	}{
		{"removed", func(swarm.Service) []swarm.Service { return nil }, domain.ServiceRemoved, false, false},
		{"label removed", func(svc swarm.Service) []swarm.Service {
			svc.Spec.Labels = nil
			return []swarm.Service{svc}
		}, domain.ScheduleRemoved, false, true},
		{"recreated", func(svc swarm.Service) []swarm.Service {
			svc.ID = "replacement"
			return []swarm.Service{svc}
		}, domain.BindingChanged, true, true},
		{"schedule edited", func(svc swarm.Service) []swarm.Service {
			svc.Spec.Labels[validator.ScheduleLabel] = "*/2 * * * *"
			return []swarm.Service{svc}
		}, domain.ScheduleChanged, true, true},
		{"timezone edited", func(svc swarm.Service) []swarm.Service {
			svc.Spec.Labels[validator.ScheduleLabel] = "CRON_TZ=Europe/Moscow * * * * *"
			return []swarm.Service{svc}
		}, domain.ScheduleChanged, true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newFixture(t)
			svc := dailyAt0001()
			job := f.start(svc)
			f.now = job.NextDueAt.Add(3 * time.Minute)
			f.docker.EXPECT().ListServices(f.ctx).Return(tc.edit(svc), nil)
			require.NoError(t, f.engine.Discover(f.ctx))
			updated, err := f.store.Job(f.ctx, job.ID)
			require.NoError(t, err)
			assert.Equal(t, tc.active, updated.Active)
			assert.Equal(t, tc.exists, updated.ServiceExists)
			if tc.active {
				require.NotNil(t, updated.NextDueAt)
				assert.True(t, updated.NextDueAt.After(f.now))
			} else {
				assert.Nil(t, updated.NextDueAt)
			}
			events, err := f.store.JobAudit(f.ctx, job.ID)
			require.NoError(t, err)
			require.Len(t, events, 1)
			assert.Equal(t, string(tc.reason), value(events[0].Reason))
			assert.Equal(t, job.NextDueAt, events[0].GapFrom)
			assert.Equal(t, f.now, events[0].GapTo.Time)
		})
	}
}

func TestStartupDowntimeIsAtomicAndBounded(t *testing.T) {
	f := newFixture(t)
	svc := service(0)
	job := f.start(svc)
	before := f.now
	f.now = f.now.AddDate(0, 0, 7)
	f.engine = f.freshEngine()
	f.expectStartup(svc)
	require.NoError(t, f.engine.Start(f.ctx))
	audit, err := f.store.JobAudit(f.ctx, job.ID)
	require.NoError(t, err)
	require.Len(t, audit, 1)
	assert.Equal(t, "schedule_gap", audit[0].Type)
	assert.Equal(t, before.Add(time.Minute), audit[0].GapFrom.Time)
	assert.Equal(t, f.now.Add(-61*time.Minute), audit[0].GapTo.Time)
	assert.Equal(t, 10019, value(audit[0].GapCount))
	for minute := range 60 {
		at := domain.At(f.now.Add(-time.Duration(minute+1) * time.Minute))
		run, err := f.store.RunForDue(f.ctx, job.ID, at)
		require.NoError(t, err)
		assert.Equal(t, domain.Missed, run.Status)
		assert.False(t, run.HoldsSlot)
		assert.Equal(t, domain.CollectionNotStarted, run.CollectionStatus)
	}
	_, err = f.store.RunForDue(f.ctx, job.ID, domain.At(f.now.Add(-61*time.Minute)))
	require.ErrorIs(t, err, storage.ErrNotFound)
	_, err = f.store.RunForDue(f.ctx, job.ID, domain.At(f.now))
	require.ErrorIs(t, err, storage.ErrNotFound, "startup must not launch or miss the current occurrence")
	saved, err := f.store.Job(f.ctx, job.ID)
	require.NoError(t, err)
	assert.Equal(t, f.now, saved.NextDueAt.Time)
	f.expectObservation(svc, nil)
	f.docker.EXPECT().UpdateService(f.ctx, svc.ID, svc.Version, gomock.Any()).Return(nil)
	require.NoError(t, f.engine.Poll(f.ctx))
	current, err := f.store.RunForDue(f.ctx, job.ID, domain.At(f.now))
	require.NoError(t, err)
	assert.Equal(t, domain.Pending, current.Status)
	again, err := f.store.JobAudit(f.ctx, job.ID)
	require.NoError(t, err)
	assert.Len(t, again, 2)
	assert.Contains(t, again, audit[0])
	assert.ElementsMatch(t, []string{"schedule_gap", dispatchEvent}, []string{again[0].Type, again[1].Type})
}

func TestScheduleTolerance(t *testing.T) {
	for _, tc := range []struct {
		name           string
		late           time.Duration
		expireInFlight bool
		want           domain.Status
	}{
		{"inside at 59 seconds", 59 * time.Second, false, domain.Pending},
		{"strictly outside at 60 seconds", time.Minute, false, domain.Missed},
		{"expires during observation", 59 * time.Second, true, domain.Missed},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newFixture(t)
			svc := dailyAt0001()
			job := f.start(svc)
			f.now = job.NextDueAt.Add(tc.late)
			f.engine = f.freshEngine()
			f.expectStartup(svc)
			require.NoError(t, f.engine.Start(f.ctx))
			var prepared bool
			if tc.late < dueTolerance {
				prepared = true
				gomock.InOrder(
					f.docker.EXPECT().InspectService(gomock.Any(), svc.ID).Return(svc, nil),
					f.docker.EXPECT().ListTasks(gomock.Any(), svc.ID).Return(nil, nil),
					f.docker.EXPECT().InspectService(gomock.Any(), svc.ID).DoAndReturn(
						func(context.Context, string) (swarm.Service, error) {
							if tc.expireInFlight {
								f.now = f.now.Add(time.Second)
							}
							return svc, nil
						}),
				)
			}
			if tc.want == domain.Pending {
				f.docker.EXPECT().UpdateService(f.ctx, svc.ID, svc.Version, gomock.Any()).Return(nil)
			}
			if prepared {
				_, err := f.store.RunForDue(f.ctx, job.ID, *job.NextDueAt)
				require.ErrorIs(t, err, storage.ErrNotFound, "startup must finish before launching a due run")
			}
			require.NoError(t, f.engine.Poll(f.ctx))
			run, err := f.store.RunForDue(f.ctx, job.ID, *job.NextDueAt)
			require.NoError(t, err)
			assert.Equal(t, tc.want, run.Status)
		})
	}
}

func TestScheduledSkipForHolder(t *testing.T) {
	for _, status := range []domain.Status{domain.Executing, domain.Unknown} {
		t.Run(string(status), func(t *testing.T) {
			f := newFixture(t)
			svc := service(0)
			job := f.start(svc)
			f.now = job.NextDueAt.Time
			holder := newRun(job, svc.ID, domain.Manual, f.now)
			holder.Status = status
			require.NoError(t, f.store.InsertRun(f.ctx, holder))
			parsed, err := f.engine.validator.Validate(svc)
			require.Empty(t, err)
			run, reserveErr := f.engine.reserveScheduled(f.ctx, job, parsed, f.now)
			require.NoError(t, reserveErr)
			assert.Equal(t, domain.Skipped, run.Status)
			assert.Equal(t, occupied(holder).Code, value(run.Reason))
			assert.Equal(t, holder.ID, value(run.BlockingRunID))
			state, saveErr := f.store.Job(f.ctx, job.ID)
			require.NoError(t, saveErr)
			assert.Equal(t, f.now.Add(time.Minute), state.NextDueAt.Time)
		})
	}
}

func TestDiscoveryFailureDoesNotRemoveJobs(t *testing.T) {
	f := newFixture(t)
	job := f.start(service(0))
	reading := errors.New("inventory interrupted")
	f.docker.EXPECT().ListServices(f.ctx).Return(nil, reading)
	require.ErrorIs(t, f.engine.Discover(f.ctx), reading)
	saved, err := f.store.Job(f.ctx, job.ID)
	require.NoError(t, err)
	assert.Equal(t, job, saved)
}

func TestExpiredDueDoesNotSwallowEligibleOccurrence(t *testing.T) {
	t.Run("poll launches eligible minute after single miss", func(t *testing.T) {
		f := newFixture(t)
		svc := service(0)
		job := f.start(svc)
		missedDue := job.NextDueAt.Time
		eligibleDue := missedDue.Add(time.Minute)
		f.now = eligibleDue.Add(2 * time.Second)
		f.expectObservation(svc, nil)
		f.docker.EXPECT().UpdateService(gomock.Any(), svc.ID, svc.Version, gomock.Any()).Return(nil).Times(1)
		require.NoError(t, f.engine.Poll(f.ctx))

		missed, err := f.store.RunForDue(f.ctx, job.ID, domain.At(missedDue))
		require.NoError(t, err)
		assert.Equal(t, domain.Missed, missed.Status)
		assert.Equal(t, domain.Expired, value(missed.Reason))

		launched, err := f.store.RunForDue(f.ctx, job.ID, domain.At(eligibleDue))
		require.NoError(t, err)
		assert.Equal(t, domain.Pending, launched.Status)
		assert.True(t, launched.HoldsSlot)

		updated, err := f.store.Job(f.ctx, job.ID)
		require.NoError(t, err)
		assert.Equal(t, eligibleDue.Add(time.Minute), updated.NextDueAt.Time)
	})

	t.Run("boundary 59s vs 60s and restart handoff", func(t *testing.T) {
		f := newFixture(t)
		svc := service(0)
		job := f.start(svc)
		firstDue := job.NextDueAt.Time
		secondDue := firstDue.Add(time.Minute)

		// At 59s late, firstDue is still eligible.
		f.now = firstDue.Add(59 * time.Second)
		f.engine = f.freshEngine()
		f.expectStartup(svc)
		require.NoError(t, f.engine.Start(f.ctx))
		_, err := f.store.RunForDue(f.ctx, job.ID, domain.At(firstDue))
		require.ErrorIs(t, err, storage.ErrNotFound)

		// At exactly 60s late (secondDue), Start records firstDue as missed and leaves secondDue pending for Poll.
		f.now = firstDue.Add(time.Minute)
		f.engine = f.freshEngine()
		f.expectStartup(svc)
		require.NoError(t, f.engine.Start(f.ctx))
		missed, err := f.store.RunForDue(f.ctx, job.ID, domain.At(firstDue))
		require.NoError(t, err)
		assert.Equal(t, domain.Missed, missed.Status)
		_, err = f.store.RunForDue(f.ctx, job.ID, domain.At(secondDue))
		require.ErrorIs(t, err, storage.ErrNotFound)

		f.expectObservation(svc, nil)
		f.docker.EXPECT().UpdateService(gomock.Any(), svc.ID, svc.Version, gomock.Any()).Return(nil).Times(1)
		require.NoError(t, f.engine.Poll(f.ctx))
		launched, err := f.store.RunForDue(f.ctx, job.ID, domain.At(secondDue))
		require.NoError(t, err)
		assert.Equal(t, domain.Pending, launched.Status)
	})
}

func TestSlowJobDoesNotDelayIndependentJobs(t *testing.T) {
	t.Run("job B dispatches while job A blocks on InspectNode", func(t *testing.T) {
		f := newFixture(t)
		svcA := service(1)
		svcA.ID, svcA.Spec.Name = "svc-a", "job-a"
		svcB := service(0)
		svcB.ID, svcB.Spec.Name = "svc-b", "job-b"
		f.expectStartup(svcA, svcB)
		require.NoError(t, f.engine.Start(f.ctx))

		jobs, err := f.store.Jobs(f.ctx)
		require.NoError(t, err)
		require.Len(t, jobs, 2)
		var jobA, jobB domain.Job
		for _, job := range jobs {
			if job.ServiceName == "job-a" {
				jobA = job
			} else {
				jobB = job
			}
		}

		// Job A holds slot on an active run whose task resides on a stalled node.
		heldRun := newRun(jobA, svcA.ID, domain.Scheduler, f.now)
		heldRun.Stage = domain.Dispatched
		require.NoError(t, f.store.InsertRun(f.ctx, heldRun))
		prevTask := taskFor(svcA, "task-a", f.now.Add(-time.Second), swarm.TaskStateRunning)
		prevTask.NodeID = "slow-node"

		// Defer Job A's next schedule so only held-run reconciliation hits slow InspectNode; keep Job B due now.
		f.now = jobB.NextDueAt.Time
		nodeEntered := make(chan struct{})
		releaseA := make(chan struct{})
		dispatchedB := make(chan struct{})

		f.docker.EXPECT().InspectService(gomock.Any(), svcA.ID).Return(svcA, nil)
		f.docker.EXPECT().ListTasks(gomock.Any(), svcA.ID).Return([]swarm.Task{prevTask}, nil)
		f.docker.EXPECT().InspectNode(gomock.Any(), "slow-node").DoAndReturn(
			func(context.Context, string) (swarm.Node, error) {
				close(nodeEntered)
				<-releaseA
				return readyNode("slow-node"), nil
			})
		f.docker.EXPECT().InspectService(gomock.Any(), svcA.ID).Return(svcA, nil)

		f.docker.EXPECT().InspectService(gomock.Any(), svcB.ID).Return(svcB, nil).Times(2)
		f.docker.EXPECT().ListTasks(gomock.Any(), svcB.ID).Return(nil, nil)
		f.docker.EXPECT().UpdateService(gomock.Any(), svcB.ID, svcB.Version, gomock.Any()).DoAndReturn(
			func(context.Context, string, swarm.Version, swarm.ServiceSpec) error {
				close(dispatchedB)
				return nil
			})

		pollDone := make(chan error, 1)
		go func() { pollDone <- f.engine.Poll(f.ctx) }()

		select {
		case <-nodeEntered:
		case <-time.After(5 * time.Second):
			t.Fatal("job A did not enter InspectNode")
		}
		select {
		case <-dispatchedB:
		case <-time.After(5 * time.Second):
			close(releaseA)
			t.Fatal("job B was delayed by slow job A observation")
		}
		close(releaseA)
		require.NoError(t, <-pollDone)

		runB, err := f.store.RunForDue(f.ctx, jobB.ID, *jobB.NextDueAt)
		require.NoError(t, err)
		assert.Equal(t, domain.Pending, runB.Status)
		_ = jobA
	})

	t.Run("observe timeout bounds stalled job without failing poll", func(t *testing.T) {
		f := newFixture(t)
		f.engine.options.ObserveTimeout = 40 * time.Millisecond
		svc := service(0)
		job := f.start(svc)
		run := newRun(job, svc.ID, domain.Scheduler, f.now)
		run.Stage = domain.Dispatched
		require.NoError(t, f.store.InsertRun(f.ctx, run))

		f.docker.EXPECT().InspectService(gomock.Any(), svc.ID).DoAndReturn(
			func(ctx context.Context, _ string) (swarm.Service, error) {
				<-ctx.Done()
				return swarm.Service{}, ctx.Err()
			})
		start := time.Now()
		require.NoError(t, f.engine.Poll(f.ctx))
		assert.Less(t, time.Since(start), time.Second)
		saved, err := f.store.Run(f.ctx, run.ID)
		require.NoError(t, err)
		assert.Equal(t, domain.Unknown, saved.Status)
		assert.True(t, saved.HoldsSlot)
	})

	t.Run("simultaneous scheduled poll and manual launch for same job dispatch once", func(t *testing.T) {
		f := newFixture(t)
		svc := service(0)
		job := f.start(svc)
		f.now = job.NextDueAt.Time

		f.docker.EXPECT().InspectService(gomock.Any(), svc.ID).Return(svc, nil).AnyTimes()
		f.docker.EXPECT().ListTasks(gomock.Any(), svc.ID).Return(nil, nil).AnyTimes()
		f.docker.EXPECT().UpdateService(gomock.Any(), svc.ID, svc.Version, gomock.Any()).Return(nil).Times(1)

		var wg sync.WaitGroup
		wg.Go(func() { assert.NoError(t, f.engine.Poll(f.ctx)) })
		wg.Go(func() { _, _ = f.engine.StartRun(f.ctx, request(job, svc, "manual")) })
		wg.Wait()

		holder, err := f.store.Holder(f.ctx, job.ID)
		require.NoError(t, err)
		assert.True(t, holder.HoldsSlot)
	})
}

func TestIncompatibleSpecPreservesScheduleAndSkipsDue(t *testing.T) {
	f := newFixture(t)
	svc := service(0)
	svc.Spec.TaskTemplate.RestartPolicy.Condition = swarm.RestartPolicyConditionAny
	job := f.start(svc)
	assert.Equal(t, domain.RestartPolicyMustBeNone, value(job.SpecError))
	require.NotNil(t, job.NextDueAt)

	dueOne := job.NextDueAt.Time
	dueTwo := dueOne.Add(time.Minute)
	f.now = dueOne
	f.expectObservation(svc, nil)
	require.NoError(t, f.engine.Poll(f.ctx))
	f.now = dueTwo
	f.expectObservation(svc, nil)
	require.NoError(t, f.engine.Poll(f.ctx))

	for _, at := range []time.Time{dueOne, dueTwo} {
		skipped, err := f.store.RunForDue(f.ctx, job.ID, domain.At(at))
		require.NoError(t, err)
		assert.Equal(t, domain.Skipped, skipped.Status)
		assert.Equal(t, domain.RestartPolicyMustBeNone, value(skipped.Reason))
		assert.False(t, skipped.HoldsSlot)
	}

	// Fix restart_policy without dropping prior skipped history.
	svc.Spec.TaskTemplate.RestartPolicy.Condition = swarm.RestartPolicyConditionNone
	f.docker.EXPECT().ListServices(gomock.Any()).Return([]swarm.Service{svc}, nil)
	require.NoError(t, f.engine.Discover(f.ctx))
	fixed, err := f.store.Job(f.ctx, job.ID)
	require.NoError(t, err)
	assert.Nil(t, fixed.SpecError)
	require.NotNil(t, fixed.NextDueAt)
	assert.Equal(t, dueTwo.Add(time.Minute), fixed.NextDueAt.Time)
	audit, err := f.store.JobAudit(f.ctx, job.ID)
	require.NoError(t, err)
	assert.Empty(t, audit)
}

func TestDiscoveryRejectsImpossibleSchedule(t *testing.T) {
	f := newFixture(t)
	impossible := service(0)
	impossible.ID, impossible.Spec.Name = "feb31", "feb31"
	impossible.Spec.Labels[validator.ScheduleLabel] = "0 0 31 2 *"

	leap := service(0)
	leap.ID, leap.Spec.Name = "feb29", "feb29"
	leap.Spec.Labels[validator.ScheduleLabel] = "0 0 29 2 *"

	f.expectStartup(impossible, leap)
	require.NoError(t, f.engine.Start(f.ctx))
	jobs, err := f.store.Jobs(f.ctx)
	require.NoError(t, err)
	require.Len(t, jobs, 2)
	byName := map[string]domain.Job{}
	for _, job := range jobs {
		byName[job.ServiceName] = job
	}
	assert.Equal(t, domain.InvalidSchedule, value(byName["feb31"].SpecError))
	assert.Nil(t, byName["feb31"].NextDueAt)
	assert.Nil(t, byName["feb29"].SpecError)
	require.NotNil(t, byName["feb29"].NextDueAt)
	assert.Equal(t, time.Date(2028, time.February, 29, 0, 0, 0, 0, time.UTC), byName["feb29"].NextDueAt.Time)
}

func TestEngineErrorLogsIncludeCauseWithoutSecrets(t *testing.T) {
	f := newFixture(t)
	var buf bytes.Buffer
	f.engine.options.Logger = slog.New(slog.NewJSONHandler(&buf, nil))
	svc := service(0)
	job := f.start(svc)
	run, _ := f.launch(job, svc, context.DeadlineExceeded)

	f.docker.EXPECT().InspectService(gomock.Any(), svc.ID).
		Return(swarm.Service{}, errors.New("dial https://admin:topsecret@docker.internal:2376 failed"))
	require.NoError(t, f.engine.Poll(f.ctx))
	logged := buf.String()
	assert.Contains(t, logged, `"operation":"reconcile_run"`)
	assert.Contains(t, logged, `"run_id":"`+run.ID+`"`)
	assert.Contains(t, logged, "docker.internal:2376")
	assert.NotContains(t, logged, "topsecret")
}

func TestSpecChangeBetweenDiscoveryAndDue(t *testing.T) {
	t.Run("any to none before due dispatches live service", func(t *testing.T) {
		f := newFixture(t)
		svc := dailyAt0001()
		svc.Spec.TaskTemplate.RestartPolicy.Condition = swarm.RestartPolicyConditionAny
		job := f.start(svc)
		assert.Equal(t, domain.RestartPolicyMustBeNone, value(job.SpecError))
		require.NotNil(t, job.NextDueAt)

		// Service is fixed to none 5s before 00:01 without waiting for next Discover.
		svc.Spec.TaskTemplate.RestartPolicy.Condition = swarm.RestartPolicyConditionNone
		svc.Version.Index++
		f.now = job.NextDueAt.Time
		f.expectObservation(svc, nil)
		f.docker.EXPECT().UpdateService(gomock.Any(), svc.ID, svc.Version, gomock.Any()).Return(nil).Times(1)
		require.NoError(t, f.engine.Poll(f.ctx))

		launched, err := f.store.RunForDue(f.ctx, job.ID, *job.NextDueAt)
		require.NoError(t, err)
		assert.Equal(t, domain.Pending, launched.Status)
		assert.True(t, launched.HoldsSlot)
	})

	for _, discoverFirst := range []bool{true, false} {
		name := "none to any poll before discover"
		if discoverFirst {
			name = "none to any discover before poll"
		}
		t.Run(name, func(t *testing.T) {
			f := newFixture(t)
			svc := dailyAt0001()
			job := f.start(svc)
			dueAt := *job.NextDueAt

			svc.Spec.TaskTemplate.RestartPolicy.Condition = swarm.RestartPolicyConditionAny
			svc.Version.Index++
			if discoverFirst {
				f.docker.EXPECT().ListServices(gomock.Any()).Return([]swarm.Service{svc}, nil)
				require.NoError(t, f.engine.Discover(f.ctx))
			}
			f.now = dueAt.Time
			f.expectObservation(svc, nil)
			require.NoError(t, f.engine.Poll(f.ctx))

			skipped, err := f.store.RunForDue(f.ctx, job.ID, dueAt)
			require.NoError(t, err)
			assert.Equal(t, domain.Skipped, skipped.Status)
			assert.Equal(t, domain.RestartPolicyMustBeNone, value(skipped.Reason))
			assert.False(t, skipped.HoldsSlot)
		})
	}

	t.Run("docker read error during prepare records failed not skipped", func(t *testing.T) {
		f := newFixture(t)
		svc := dailyAt0001()
		job := f.start(svc)
		dueAt := *job.NextDueAt
		f.now = dueAt.Time
		f.docker.EXPECT().InspectService(gomock.Any(), svc.ID).Return(swarm.Service{}, errors.New("daemon down"))
		require.NoError(t, f.engine.Poll(f.ctx))

		failed, err := f.store.RunForDue(f.ctx, job.ID, dueAt)
		require.NoError(t, err)
		assert.Equal(t, domain.Failed, failed.Status)
		assert.Equal(t, domain.ServiceUnavailable, value(failed.Reason))
		assert.False(t, failed.HoldsSlot)
	})
}

func TestDueJobsPrioritizedAheadOfBackgroundReconciles(t *testing.T) {
	const bgCount = 48
	f := newFixture(t)
	services, bgIDs := seedBackgroundAndDueServices(f, bgCount)
	f.expectStartup(services...)
	require.NoError(t, f.engine.Start(f.ctx))

	jobsByName := loadJobsByName(t, f)
	for _, svcID := range bgIDs {
		job := jobsByName[svcID]
		held := newRun(job, svcID, domain.Manual, f.now)
		held.Stage = domain.Dispatched
		require.NoError(t, f.store.InsertRun(f.ctx, held))
	}
	dueHeldJob := jobsByName["due-held"]
	dueHeldRun := newRun(dueHeldJob, "due-held", domain.Manual, f.now)
	dueHeldRun.Stage = domain.Dispatched
	require.NoError(t, f.store.InsertRun(f.ctx, dueHeldRun))
	dueFreeJob := jobsByName["due-free"]

	bgGate := make(chan struct{})
	dueDispatched := make(chan struct{})
	setupPriorityMocks(f, services, bgGate, dueDispatched)

	f.now = dueFreeJob.NextDueAt.Time
	pollDone := make(chan error, 1)
	go func() { pollDone <- f.engine.Poll(f.ctx) }()

	select {
	case <-dueDispatched:
	case <-time.After(5 * time.Second):
		close(bgGate)
		t.Fatal("due job was starved by background reconciles")
	}
	close(bgGate)
	require.NoError(t, <-pollDone)

	freeRun, err := f.store.RunForDue(f.ctx, dueFreeJob.ID, *dueFreeJob.NextDueAt)
	require.NoError(t, err)
	assert.Equal(t, domain.Pending, freeRun.Status)
	skippedRun, err := f.store.RunForDue(f.ctx, dueHeldJob.ID, *dueHeldJob.NextDueAt)
	require.NoError(t, err)
	assert.Equal(t, domain.Skipped, skippedRun.Status)
	assert.Equal(t, domain.PreviousUncertain, value(skippedRun.Reason))
}

func seedBackgroundAndDueServices(f *fixture, bgCount int) ([]swarm.Service, []string) {
	services := make([]swarm.Service, 0, bgCount+2)
	bgIDs := make([]string, 0, bgCount)
	for i := range bgCount {
		svc := service(0)
		svc.ID = "bg-" + string(rune('a'+i/26)) + string(rune('a'+i%26))
		svc.Spec.Name = svc.ID
		svc.Spec.Labels[validator.ScheduleLabel] = "0 12 * * *"
		services = append(services, svc)
		bgIDs = append(bgIDs, svc.ID)
	}
	dueFree := dailyAt0001()
	dueFree.ID, dueFree.Spec.Name = "due-free", "due-free"
	dueHeld := dailyAt0001()
	dueHeld.ID, dueHeld.Spec.Name = "due-held", "due-held"
	return append(services, dueFree, dueHeld), bgIDs
}

func loadJobsByName(t *testing.T, f *fixture) map[string]domain.Job {
	t.Helper()
	jobs, err := f.store.Jobs(f.ctx)
	require.NoError(t, err)
	out := make(map[string]domain.Job, len(jobs))
	for _, job := range jobs {
		out[job.ServiceName] = job
	}
	return out
}

func setupPriorityMocks(
	f *fixture, services []swarm.Service, bgGate <-chan struct{}, dueDispatched chan<- struct{},
) {
	dueFree := services[len(services)-2]
	dueHeld := services[len(services)-1]
	f.expectObservation(dueFree, nil)
	f.docker.EXPECT().UpdateService(gomock.Any(), dueFree.ID, dueFree.Version, gomock.Any()).DoAndReturn(
		func(context.Context, string, swarm.Version, swarm.ServiceSpec) error {
			close(dueDispatched)
			return nil
		}).Times(1)
	f.expectObservation(dueHeld, nil)
	for _, bg := range services[:len(services)-2] {
		f.docker.EXPECT().InspectService(gomock.Any(), bg.ID).DoAndReturn(
			func(context.Context, string) (swarm.Service, error) {
				<-bgGate
				return swarm.Service{}, context.DeadlineExceeded
			}).Times(1)
	}
}
