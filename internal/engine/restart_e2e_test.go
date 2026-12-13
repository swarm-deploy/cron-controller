//go:build e2e

package engine

import (
	"context"
	"testing"
	"time"

	"github.com/docker/docker/api/types/swarm"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"github.com/swarm-deploy/cron-controller/internal/domain"
	"github.com/swarm-deploy/cron-controller/internal/storage"
)

func TestControllerRestartE2E(t *testing.T) {
	f := newFixture(t)
	svc := service(0)
	job := f.start(svc)
	f.now = job.NextDueAt.Time
	f.expectObservation(svc, nil)
	updated := svc
	f.docker.EXPECT().UpdateService(f.ctx, svc.ID, svc.Version, gomock.Any()).
		DoAndReturn(func(_ context.Context, _ string, _ swarm.Version, spec swarm.ServiceSpec) error {
			updated.Spec = spec
			updated.Version.Index++
			return context.DeadlineExceeded
		})
	require.NoError(t, f.engine.Poll(f.ctx))
	reserved, err := f.store.Holder(f.ctx, job.ID)
	require.NoError(t, err)
	assert.Equal(t, domain.Unknown, reserved.Status)
	assert.Equal(t, job.NextDueAt, reserved.ScheduledAt)

	require.NoError(t, f.store.Close())
	reopened, err := storage.Open(f.ctx, f.path)
	require.NoError(t, err)
	f.store = reopened
	f.engine = f.freshEngine()
	f.now = f.now.Add(10 * time.Second)
	task := taskFor(updated, "new task", reserved.CreatedAt.Add(time.Second), swarm.TaskStateComplete)
	f.expectStartup(updated)
	f.expectObservation(updated, []swarm.Node{readyNode("node")}, task)
	require.NoError(t, f.engine.Start(f.ctx))
	assert.True(t, f.engine.Ready())
	recovered, err := f.store.RunForDue(f.ctx, job.ID, *reserved.ScheduledAt)
	require.NoError(t, err)
	assert.Equal(t, reserved.ID, recovered.ID)
	assert.Equal(t, domain.Succeeded, recovered.Status)
	assert.False(t, recovered.HoldsSlot)
	saved, err := f.store.Job(f.ctx, job.ID)
	require.NoError(t, err)
	assert.Equal(t, job.NextDueAt.Add(time.Minute), saved.NextDueAt.Time)
	require.NoError(t, f.engine.Poll(f.ctx))
}
