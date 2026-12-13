package grpcserver

import (
	"context"
	"errors"

	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/swarm-deploy/cron-controller/internal/domain"
	"github.com/swarm-deploy/cron-controller/internal/schedule"
	"github.com/swarm-deploy/cron-controller/internal/storage"
	pb "github.com/swarm-deploy/cron-controller/pkg/grpc-api/croncontroller/v1"
)

// ListJobs returns discovered schedules and persisted execution summaries.
func (s *Server) ListJobs(ctx context.Context, _ *pb.ListJobsRequest) (*pb.ListJobsResponse, error) {
	jobs, err := s.store.Jobs(ctx)
	if err != nil {
		return nil, rpcError(err)
	}
	result := &pb.ListJobsResponse{LastReconcileAt: timePB(s.engine.LastReconcile())}
	for _, job := range jobs {
		message, jobErr := s.jobPB(ctx, job, result.LastReconcileAt)
		if jobErr != nil {
			return nil, jobErr
		}
		result.Jobs = append(result.Jobs, message)
	}
	return result, nil
}

func (s *Server) jobPB(ctx context.Context, job domain.Job, last *timestamppb.Timestamp) (*pb.Job, error) {
	result := &pb.Job{
		JobId: job.ID, ServiceName: job.ServiceName, StackName: job.StackName, CurrentServiceId: value(job.CurrentServiceID),
		ServiceExists: job.ServiceExists, Active: job.Active, ScheduleExpr: job.ScheduleExpr, EffectiveTz: job.EffectiveTZ,
		NextDueAt: datePB(job.NextDueAt), NextDueTimes: nextTimes(job), SpecError: string(value(job.SpecError)),
		MappingError: string(value(job.MappingError)), ObservedVersion: job.ObservedVersion, LastReconcileAt: last,
	}
	if err := s.jobBlock(ctx, job, result); err != nil {
		return nil, err
	}
	var err error
	result.LastRun, err = s.latest(ctx, job.ID, false)
	if err != nil {
		return nil, err
	}
	result.LastSuccessRun, err = s.latest(ctx, job.ID, true)
	if err != nil {
		return nil, err
	}
	return result, nil
}

func (s *Server) jobBlock(ctx context.Context, job domain.Job, result *pb.Job) error {
	holder, err := s.store.Holder(ctx, job.ID)
	if err != nil && !errors.Is(err, storage.ErrNotFound) {
		return rpcError(err)
	}
	switch {
	case job.SpecError != nil:
		result.BlockReason = string(*job.SpecError)
	case err == nil:
		reason := domain.PreviousActive
		if holder.Status == domain.Unknown {
			reason = domain.PreviousUncertain
		}
		result.BlockReason, result.BlockingRunId = string(reason), holder.ID
	case !job.ServiceExists:
		result.BlockReason = string(domain.ServiceRemoved)
	}
	result.Blocked = result.BlockReason != ""
	return nil
}

func (s *Server) latest(ctx context.Context, jobID string, successOnly bool) (*pb.Run, error) {
	run, err := s.store.LatestRun(ctx, jobID, successOnly)
	switch {
	case errors.Is(err, storage.ErrNotFound):
		return nil, nil //nolint:nilnil // An absent latest run is an optional response field.
	case err != nil:
		return nil, rpcError(err)
	default:
		return runPB(run)
	}
}

func nextTimes(job domain.Job) []*timestamppb.Timestamp {
	if job.NextDueAt == nil {
		return nil
	}
	parsed, err := schedule.Parse(job.ScheduleExpr, job.EffectiveTZ)
	if err != nil {
		return nil
	}
	const occurrences = 3
	var result []*timestamppb.Timestamp
	for at := job.NextDueAt.Time; !at.IsZero() && len(result) < occurrences; at = parsed.Next(at) {
		result = append(result, timePB(at))
	}
	return result
}
