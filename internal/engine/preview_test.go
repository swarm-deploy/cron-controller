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
)

func TestPreviewVisibleFieldsAndRerun(t *testing.T) {
	f := newFixture(t)
	svc := service(0)
	job := f.start(svc)
	run, updated := f.launch(job, svc, nil)
	task := taskFor(updated, "new task", f.now.Add(time.Second), swarm.TaskStateComplete)
	f.now = f.now.Add(3 * time.Second)
	node := []swarm.Node{readyNode("node")}
	f.expectObservation(updated, node, task)
	require.NoError(t, f.engine.Poll(f.ctx))

	f.expectObservation(updated, node, task)
	preview, err := f.engine.GetLaunchPreview(f.ctx, job.ID, run.ID)
	require.NoError(t, err)
	assert.True(t, preview.CanStart)
	assert.Equal(t, "visible_fields_only", preview.ComparisonScope)
	require.NotNil(t, preview.Original)
	require.NotNil(t, preview.Current)
	assert.Contains(t, preview.Diff, "service_version")
	assert.Contains(t, preview.Diff, "replicas")
	assert.NotContains(t, preview.Diff, "env")
	assert.NotContains(t, preview.Diff, "env_count")

	req := request(job, updated, "rerun")
	req.RerunOf = run.ID
	f.docker.EXPECT().InspectService(f.ctx, updated.ID).Return(updated, nil)
	f.expectObservation(updated, node, task)
	f.docker.EXPECT().UpdateService(f.ctx, updated.ID, updated.Version, gomock.Any()).Return(nil)
	rerun, err := f.engine.StartRun(f.ctx, req)
	require.NoError(t, err)
	assert.Equal(t, domain.Rerun, rerun.TriggerSource)
	assert.Equal(t, run.ID, value(rerun.RerunOf))
	assert.Equal(t, task.ID, value(rerun.PreviousTaskID))
}

func TestPreviewAndRerunAcrossServiceIncarnations(t *testing.T) {
	f := newFixture(t)
	svc := service(0)
	job := f.start(svc)
	source := newRun(job, svc.ID, domain.Manual, f.now)
	f.engine.finish(&source, domain.Prepare, domain.Failed, domain.InterruptedBeforeWrite)
	require.NoError(t, f.store.InsertRun(f.ctx, source))
	svc.ID = "recreated"
	f.docker.EXPECT().ListServices(f.ctx).Return([]swarm.Service{svc}, nil)
	require.NoError(t, f.engine.Discover(f.ctx))
	f.expectObservation(svc, nil)
	preview, err := f.engine.GetLaunchPreview(f.ctx, job.ID, source.ID)
	require.NoError(t, err)
	assert.Nil(t, preview.Original)
	assert.Empty(t, preview.Diff)
	assert.False(t, preview.CanStart)
	assert.Equal(t, domain.InvalidRerun, preview.BlockReason)
	req := request(job, svc, "rerun")
	req.RerunOf = source.ID
	_, err = f.engine.StartRun(f.ctx, req)
	require.ErrorIs(t, err, domain.ErrConflict)
}

func TestVersionChangeDuringPreparation(t *testing.T) {
	f := newFixture(t)
	svc := service(0)
	job := f.start(svc)
	modified := svc
	modified.Version.Index++
	gomock.InOrder(
		f.docker.EXPECT().InspectService(f.ctx, svc.ID).Return(svc, nil),
		f.docker.EXPECT().InspectService(gomock.Any(), svc.ID).Return(svc, nil),
		f.docker.EXPECT().ListTasks(gomock.Any(), svc.ID).Return(nil, nil),
		f.docker.EXPECT().InspectService(gomock.Any(), svc.ID).Return(modified, nil),
	)
	run, err := f.engine.StartRun(f.ctx, request(job, svc, "changed"))
	require.NoError(t, err)
	assert.Equal(t, domain.Prepare, run.Stage)
	assert.Equal(t, domain.StalePreview, value(run.Reason))
	assert.False(t, run.HoldsSlot)
}

func TestCancelledDispatchPreservesUncertainty(t *testing.T) {
	f := newFixture(t)
	svc := service(0)
	job := f.start(svc)
	ctx, cancel := context.WithCancel(f.ctx)
	defer cancel()
	f.docker.EXPECT().InspectService(ctx, svc.ID).Return(svc, nil)
	f.docker.EXPECT().InspectService(gomock.Any(), svc.ID).Return(svc, nil).Times(2)
	f.docker.EXPECT().ListTasks(gomock.Any(), svc.ID).Return(nil, nil)
	f.docker.EXPECT().UpdateService(ctx, svc.ID, svc.Version, gomock.Any()).DoAndReturn(
		func(context.Context, string, swarm.Version, swarm.ServiceSpec) error {
			cancel()
			return context.Canceled
		},
	)
	run, err := f.engine.StartRun(ctx, request(job, svc, "cancelled"))
	require.NoError(t, err)
	assert.Equal(t, domain.Unknown, run.Status)
	assert.True(t, run.HoldsSlot)
	stored, err := f.store.Holder(f.ctx, job.ID)
	require.NoError(t, err)
	assert.Equal(t, run, stored)
}
