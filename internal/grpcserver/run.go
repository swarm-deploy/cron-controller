package grpcserver

import (
	"context"
	"maps"
	"slices"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/swarm-deploy/cron-controller/internal/artifacts"
	"github.com/swarm-deploy/cron-controller/internal/domain"
	"github.com/swarm-deploy/cron-controller/internal/storage"
	pb "github.com/swarm-deploy/cron-controller/pkg/grpc-api/croncontroller/v1"
)

// GetRun returns one execution, its task observations and related runs.
func (s *Server) GetRun(ctx context.Context, req *pb.GetRunRequest) (*pb.GetRunResponse, error) {
	run, err := s.lookupRun(ctx, req.GetRunId())
	if err != nil {
		return nil, err
	}
	message, err := runPB(run)
	if err != nil {
		return nil, err
	}
	tasks, err := s.store.RunTasks(ctx, run.ID)
	if err != nil {
		return nil, rpcError(err)
	}
	response := &pb.GetRunResponse{
		Run: message, SlotHeld: run.HoldsSlot, LastReconcileAt: timePB(s.engine.LastReconcile()),
	}
	for _, task := range tasks {
		item, taskErr := taskPB(task)
		if taskErr != nil {
			return nil, taskErr
		}
		response.Tasks = append(response.Tasks, item)
	}
	page, err := s.artifactPage(ctx, run.ID, nil, "", defaultPage)
	if err != nil {
		return nil, err
	}
	response.Artifacts, response.ArtifactsNextCursor = page.Artifacts, page.NextCursor
	if relationErr := s.runRelations(ctx, run, response); relationErr != nil {
		return nil, relationErr
	}
	if resolutionErr := s.runResolution(ctx, run, tasks, response); resolutionErr != nil {
		return nil, resolutionErr
	}
	return response, nil
}

func (s *Server) runRelations(ctx context.Context, run domain.Run, response *pb.GetRunResponse) error {
	reruns, err := s.store.Reruns(ctx, run.ID)
	if err != nil {
		return rpcError(err)
	}
	response.Reruns, err = runsPB(reruns)
	if err != nil || run.RerunOf == nil {
		return err
	}
	original, err := s.store.Run(ctx, *run.RerunOf)
	if err != nil {
		return rpcError(err)
	}
	response.OriginalRun, err = runPB(original)
	return err
}

func (s *Server) runResolution(
	ctx context.Context, run domain.Run, tasks []domain.RunTask, response *pb.GetRunResponse,
) error {
	job, err := s.store.Job(ctx, run.JobID)
	if err != nil {
		return rpcError(err)
	}
	response.CurrentServiceId, response.CurrentServiceVersion = value(job.CurrentServiceID), job.ObservedVersion
	response.ServiceRemoved = !job.ServiceExists
	preview := s.engine.PreviewResolution(ctx, run, tasks)
	response.CanResolve, response.ResolveBlockReason = preview.CanResolve, string(preview.BlockReason)
	if preview.ServiceRemoved || preview.ServiceVersion != nil {
		response.CurrentServiceId, response.CurrentServiceVersion = preview.ServiceID, preview.ServiceVersion
		response.ServiceRemoved = preview.ServiceRemoved
	}
	return nil
}

func (s *Server) lookupRun(ctx context.Context, id string) (domain.Run, error) {
	if id == "" {
		return domain.Run{}, status.Error(codes.InvalidArgument, "run_id is required")
	}
	run, err := s.store.Run(ctx, id)
	if err != nil {
		return domain.Run{}, rpcError(err)
	}
	return run, nil
}

// ListRunArtifacts returns an independently filtered page of sanitized projections.
func (s *Server) ListRunArtifacts(
	ctx context.Context, req *pb.ListRunArtifactsRequest,
) (*pb.ListRunArtifactsResponse, error) {
	field, err := fieldFilter(req.FieldName, req.FieldValue, req.GetFieldType())
	if err != nil {
		return nil, err
	}
	size, err := pageSize(req.GetPageSize())
	if err != nil {
		return nil, err
	}
	run, err := s.lookupRun(ctx, req.GetRunId())
	if err != nil {
		return nil, err
	}
	page, err := s.artifactPage(ctx, run.ID, field, req.GetCursor(), size)
	if err != nil {
		return nil, err
	}
	page.OutputFields, err = s.outputFields(ctx, run)
	if err != nil {
		return nil, err
	}
	return page, nil
}

func (s *Server) artifactPage(ctx context.Context, runID string, field *storage.FieldFilter, token string,
	size int,
) (*pb.ListRunArtifactsResponse, error) {
	query := queryID("artifacts", runID, field)
	after, err := parseCursor(query, token)
	if err != nil {
		return nil, err
	}
	rows, err := s.store.Artifacts(ctx, runID, field, after, size+1)
	if err != nil {
		return nil, rpcError(err)
	}
	page := &pb.ListRunArtifactsResponse{}
	if len(rows) > size {
		last := rows[size-1]
		page.NextCursor = nextCursor(query, last.ObservedAt, last.ID)
		rows = rows[:size]
	}
	for _, row := range rows {
		message, artifactErr := artifactPB(row)
		if artifactErr != nil {
			return nil, artifactErr
		}
		page.Artifacts = append(page.Artifacts, message)
	}
	return page, nil
}

func (s *Server) outputFields(ctx context.Context, run domain.Run) ([]string, error) {
	stored, err := s.store.ArtifactOutputFields(ctx, run.ID)
	if err != nil {
		return nil, rpcError(err)
	}
	tasks, err := s.store.RunTasks(ctx, run.ID)
	if err != nil {
		return nil, rpcError(err)
	}
	fields := map[string]struct{}{}
	for _, name := range stored {
		if !artifacts.SensitiveKey(name) && !artifacts.Sensitive(name) {
			fields[name] = struct{}{}
		}
	}
	for _, task := range tasks {
		rules, ruleErr := rulesPB(task)
		if ruleErr != nil {
			return nil, ruleErr
		}
		for _, name := range rules.GetOutputFields() {
			fields[name] = struct{}{}
		}
	}
	if len(tasks) == 0 {
		message, runErr := runPB(run)
		if runErr != nil {
			return nil, runErr
		}
		for _, name := range message.GetSpecSummary().GetOutputFields() {
			fields[name] = struct{}{}
		}
	}
	return slices.Sorted(maps.Keys(fields)), nil
}

// GetTaskLogs reads a bounded tail after verifying the task's ownership.
func (s *Server) GetTaskLogs(ctx context.Context, req *pb.GetTaskLogsRequest) (*pb.GetTaskLogsResponse, error) {
	if req.GetRunId() == "" || req.GetTaskId() == "" {
		return nil, status.Error(codes.InvalidArgument, "run_id and task_id are required")
	}
	if !s.engine.Ready() {
		return nil, rpcError(domain.ErrNotReady)
	}
	logs, err := s.collector.TaskLogs(ctx, req.GetRunId(), req.GetTaskId(), int(req.GetTail()))
	if err != nil {
		return nil, rpcError(err)
	}
	response := &pb.GetTaskLogsResponse{Availability: logs.Availability, Reason: logs.Reason, Truncated: logs.Truncated}
	for _, line := range logs.Lines {
		response.Lines = append(response.Lines, &pb.LogLine{
			Timestamp: timePB(line.Timestamp), Stream: line.Stream, Text: line.Text,
		})
	}
	return response, nil
}
