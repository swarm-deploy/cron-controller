package engine

import (
	"context"
	"errors"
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
			svc := service(0)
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
			svc := service(0)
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
	assert.Equal(t, f.now.Add(-time.Hour), audit[0].GapTo.Time)
	assert.Equal(t, 10020, value(audit[0].GapCount))
	for minute := range 60 {
		at := domain.At(f.now.Add(-time.Duration(minute) * time.Minute))
		run, err := f.store.RunForDue(f.ctx, job.ID, at)
		require.NoError(t, err)
		assert.Equal(t, domain.Missed, run.Status)
		assert.False(t, run.HoldsSlot)
		assert.Equal(t, domain.CollectionNotStarted, run.CollectionStatus)
	}
	_, err = f.store.RunForDue(f.ctx, job.ID, domain.At(f.now.Add(-time.Hour)))
	require.ErrorIs(t, err, storage.ErrNotFound)
	saved, err := f.store.Job(f.ctx, job.ID)
	require.NoError(t, err)
	assert.Equal(t, f.now.Add(time.Minute), saved.NextDueAt.Time)
	require.NoError(t, f.engine.Poll(f.ctx))
	again, err := f.store.JobAudit(f.ctx, job.ID)
	require.NoError(t, err)
	assert.Equal(t, audit, again)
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
			svc := service(0)
			job := f.start(svc)
			f.now = job.NextDueAt.Add(tc.late)
			f.engine = f.freshEngine()
			f.expectStartup(svc)
			require.NoError(t, f.engine.Start(f.ctx))
			var prepared bool
			if tc.late < dueTolerance {
				prepared = true
				gomock.InOrder(
					f.docker.EXPECT().InspectService(f.ctx, svc.ID).Return(svc, nil),
					f.docker.EXPECT().ListTasks(f.ctx, svc.ID).Return(nil, nil),
					f.docker.EXPECT().InspectService(f.ctx, svc.ID).DoAndReturn(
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
