package grpcserver

import (
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/swarm-deploy/cron-controller/internal/artifacts"
	"github.com/swarm-deploy/cron-controller/internal/domain"
	pb "github.com/swarm-deploy/cron-controller/pkg/grpc-api/croncontroller/v1"
)

func TestListServiceRunsWithArtifactsAndContinuation(t *testing.T) {
	f := newFixture(t)
	client := f.client()
	ctx := t.Context()
	at := f.now.Add(-time.Hour)
	for i := range defaultPage {
		f.seedRun(fmt.Sprintf("earlier-%02d", i), at.Add(-time.Duration(i)*time.Minute), domain.Succeeded, domain.CollectionCollected, nil)
	}
	scheduled := domain.At(f.now)
	require.NoError(t, f.store.InsertRun(ctx, domain.Run{
		ID: "scheduled", JobID: f.job.ID, ServiceID: "older-incarnation",
		Stage: domain.Finished, Status: domain.Succeeded, TriggerSource: domain.Scheduler,
		ScheduledAt: &scheduled, CreatedAt: scheduled, UpdatedAt: scheduled, CollectionStatus: domain.CollectionCollected,
	}))
	other := f.job
	other.ID, other.ServiceName, other.CurrentServiceID = "other", "other-service", new("other-id")
	require.NoError(t, f.store.InsertJob(ctx, other))
	require.NoError(t, f.store.InsertRun(ctx, domain.Run{
		ID: "unrelated", JobID: other.ID, ServiceID: *other.CurrentServiceID, Stage: domain.Finished,
		Status: domain.Succeeded, TriggerSource: domain.Manual, CreatedAt: scheduled, UpdatedAt: scheduled,
		CollectionStatus: domain.CollectionCollected,
	}))

	value := artifacts.Value{Type: artifacts.String, Text: "ready"}
	for i := range serviceArtifactPage + 1 {
		f.seedArtifact("scheduled", fmt.Sprintf("artifact-%d", i), value)
	}
	f.seedArtifact("earlier-00", "manual-artifact", value)
	f.seedArtifact("unrelated", "unrelated-artifact", value)

	_, err := client.ListServiceRuns(ctx, &pb.ListServiceRunsRequest{})
	require.Equal(t, codes.InvalidArgument, status.Code(err))
	request := &pb.ListServiceRunsRequest{ServiceName: f.job.ServiceName, StackName: f.job.StackName}
	page, err := client.ListServiceRuns(ctx, request)
	require.NoError(t, err)
	require.Len(t, page.GetRuns(), defaultPage)
	require.NotEmpty(t, page.GetNextCursor())
	scheduledRun := page.GetRuns()[0]
	assert.Equal(t, "scheduled", scheduledRun.GetRun().GetRunId())
	assert.Equal(t, "scheduler", scheduledRun.GetRun().GetTriggerSource())
	require.Len(t, scheduledRun.GetArtifacts(), serviceArtifactPage)
	assert.Equal(t, "artifact-0", scheduledRun.GetArtifacts()[0].GetArtifactId())
	assert.Equal(t, "ready", scheduledRun.GetArtifacts()[0].GetFields()["value"].GetValue())
	manualRun := page.GetRuns()[1]
	assert.Equal(t, "manual", manualRun.GetRun().GetTriggerSource())
	require.Len(t, manualRun.GetArtifacts(), 1)
	assert.Equal(t, "manual-artifact", manualRun.GetArtifacts()[0].GetArtifactId())
	assert.Empty(t, manualRun.GetArtifactsNextCursor())

	more, err := client.ListRunArtifacts(ctx, &pb.ListRunArtifactsRequest{
		RunId: "scheduled", Cursor: scheduledRun.GetArtifactsNextCursor(),
	})
	require.NoError(t, err)
	require.Len(t, more.GetArtifacts(), 1)
	assert.Equal(t, fmt.Sprintf("artifact-%d", serviceArtifactPage), more.GetArtifacts()[0].GetArtifactId())
	assert.Empty(t, more.GetNextCursor())

	request.Cursor = page.GetNextCursor()
	page, err = client.ListServiceRuns(ctx, request)
	require.NoError(t, err)
	require.Len(t, page.GetRuns(), 1)
	assert.Equal(t, "earlier-19", page.GetRuns()[0].GetRun().GetRunId())
	assert.Empty(t, page.GetNextCursor())
	request.ServiceName = other.ServiceName
	_, err = client.ListServiceRuns(ctx, request)
	assert.Equal(t, codes.InvalidArgument, status.Code(err))
}

func TestStartServiceRunReplaysAfterServiceReplacement(t *testing.T) {
	f := newFixture(t)
	client := f.client()
	ctx := t.Context()
	f.docker.EXPECT().InspectService(gomock.Any(), f.service.ID).Return(f.service, nil)
	f.expectObservation(f.service)
	f.docker.EXPECT().UpdateService(gomock.Any(), f.service.ID, f.service.Version, gomock.Any()).Return(nil)

	req := &pb.StartServiceRunRequest{ServiceId: f.service.ID, Actor: "operator", IdempotencyKey: "launch"}
	result, err := client.StartServiceRun(ctx, req)
	require.NoError(t, err)
	require.NotEmpty(t, result.GetRunId())
	run, err := f.store.Run(ctx, result.GetRunId())
	require.NoError(t, err)
	assert.Equal(t, f.service.ID, run.ServiceID)
	assert.Equal(t, domain.Manual, run.TriggerSource)
	require.NotNil(t, run.Actor)
	assert.Equal(t, "operator", *run.Actor)

	f.job.CurrentServiceID = new("replacement")
	require.NoError(t, f.store.SaveJob(ctx, f.job))
	replay, err := client.StartServiceRun(ctx, req)
	require.NoError(t, err)
	assert.Equal(t, result.GetRunId(), replay.GetRunId())

	req.ServiceId = "replacement"
	_, err = client.StartServiceRun(ctx, req)
	assert.Equal(t, codes.AlreadyExists, status.Code(err))

	req.ServiceId = f.service.ID
	req.IdempotencyKey = "another-launch"
	_, err = client.StartServiceRun(ctx, req)
	assert.Equal(t, codes.NotFound, status.Code(err))
}

func TestStartServiceRunRejectsChangedVersionBeforeDispatch(t *testing.T) {
	f := newFixture(t)
	client := f.client()
	ctx := t.Context()
	f.docker.EXPECT().InspectService(gomock.Any(), f.service.ID).Return(f.service, nil)
	revised := f.service
	revised.Version.Index++
	f.expectObservation(revised)

	_, err := client.StartServiceRun(ctx, &pb.StartServiceRunRequest{
		ServiceId: f.service.ID, IdempotencyKey: "stale",
	})
	assert.Equal(t, codes.Aborted, status.Code(err))
}
