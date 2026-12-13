package grpcserver

import (
	"context"
	"errors"
	"strings"

	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/swarm-deploy/cron-controller/internal/domain"
	"github.com/swarm-deploy/cron-controller/internal/engine"
	pb "github.com/swarm-deploy/cron-controller/pkg/grpc-api/croncontroller/v1"
)

const rpcDomain = "swarm_deploy.croncontroller.v1"

// GetLaunchPreview returns the allowlisted launch inputs and admission decision.
func (s *Server) GetLaunchPreview(
	ctx context.Context, req *pb.GetLaunchPreviewRequest,
) (*pb.GetLaunchPreviewResponse, error) {
	if req.GetJobId() == "" {
		return nil, status.Error(codes.InvalidArgument, "job_id is required")
	}
	preview, err := s.engine.GetLaunchPreview(ctx, req.GetJobId(), req.GetRerunOf())
	if err != nil {
		return nil, operatorError(err)
	}
	response := &pb.GetLaunchPreviewResponse{
		JobId: preview.JobID, RerunOf: preview.RerunOf, Original: summaryPB(preview.Original),
		Current: summaryPB(preview.Current), ChangedFields: map[string]*pb.VisibleChange{},
		ComparisonScope: preview.ComparisonScope, NextDueAt: datePB(preview.NextDueAt),
		CanStart: preview.CanStart, BlockReason: string(preview.BlockReason), BlockingRunId: preview.BlockingRunID,
	}
	if preview.Original == nil && preview.RerunOf != "" {
		response.OriginalUnavailableReason = "snapshot_missing"
	}
	if preview.Current != nil {
		response.ServiceId, response.ServiceVersion = preview.Current.ServiceID, &preview.Current.ServiceVersion
	}
	for name, changed := range preview.Diff {
		response.ChangedFields[name] = &pb.VisibleChange{
			OriginalJson: string(changed.Original), CurrentJson: string(changed.Current),
		}
	}
	return response, nil
}

// StartRun validates an operator request and submits it to the durable launch workflow.
func (s *Server) StartRun(ctx context.Context, req *pb.StartRunRequest) (*pb.StartRunResponse, error) {
	if !present(req.GetJobId(), req.GetServiceId(), req.GetIdempotencyKey()) ||
		req.ServiceVersion == nil || !validOperatorSource(req.GetSource(), req.GetRerunOf()) {
		return nil, status.Error(codes.InvalidArgument, "job, service revision, and idempotency key are required")
	}
	run, err := s.engine.StartRun(ctx, engine.StartRunRequest{
		JobID: req.GetJobId(), RerunOf: req.GetRerunOf(), ServiceID: req.GetServiceId(),
		ServiceVersion: req.GetServiceVersion(), Actor: req.GetActor(),
		IdempotencyKey: req.GetIdempotencyKey(),
	})
	if err != nil {
		return nil, operatorError(err)
	}
	if rejection := launchRejection(run); rejection != nil {
		return nil, operatorError(rejection)
	}
	message, err := runPB(run)
	if err != nil {
		return nil, err
	}
	return &pb.StartRunResponse{Run: message}, nil
}

// StartServiceRun submits a manual launch for the selected Swarm service.
func (s *Server) StartServiceRun(
	ctx context.Context, req *pb.StartServiceRunRequest,
) (*pb.StartServiceRunResponse, error) {
	if !present(req.GetServiceId(), req.GetIdempotencyKey()) {
		return nil, status.Error(codes.InvalidArgument, "service_id and idempotency_key are required")
	}
	run, err := s.engine.StartServiceRun(ctx, engine.StartServiceRunRequest{
		ServiceID: req.GetServiceId(), Actor: req.GetActor(), IdempotencyKey: req.GetIdempotencyKey(),
	})
	if err != nil {
		return nil, operatorError(err)
	}
	if rejection := launchRejection(run); rejection != nil {
		return nil, operatorError(rejection)
	}
	return &pb.StartServiceRunResponse{RunId: run.ID}, nil
}

func launchRejection(run domain.Run) error {
	if run.Status != domain.Failed || run.Stage != domain.Prepare || run.Reason == nil {
		return nil
	}
	code := *run.Reason
	kind := domain.ErrUnprocessable
	switch code { //nolint:exhaustive // Other preparation failures are unprocessable requests.
	case domain.StalePreview, domain.ServiceUnavailable, domain.UnsafeIdle:
		kind = domain.ErrConflict
	}
	return &domain.OperationError{Kind: kind, Code: code}
}

func validOperatorSource(source, rerun string) bool {
	return source == "" || source == "web" || (source == string(domain.Manual) && rerun == "") ||
		(source == string(domain.Rerun) && rerun != "")
}

// ResolveRun submits an idempotent slot release tied to the previewed service.
func (s *Server) ResolveRun(ctx context.Context, req *pb.ResolveRunRequest) (*pb.ResolveRunResponse, error) {
	if !present(req.GetRunId(), req.GetServiceId(), req.GetReason(), req.GetIdempotencyKey()) ||
		(req.GetServiceRemoved() == (req.ServiceVersion != nil)) {
		return nil, status.Error(codes.InvalidArgument, "run, service, reason, and idempotency key are required")
	}
	run, err := s.engine.ResolveRun(ctx, engine.ResolveRunRequest{
		RunID: req.GetRunId(), ServiceID: req.GetServiceId(), ServiceVersion: req.ServiceVersion,
		ServiceRemoved: req.GetServiceRemoved(), Actor: req.GetActor(), Reason: req.GetReason(),
		IdempotencyKey: req.GetIdempotencyKey(),
	})
	if err != nil {
		return nil, operatorError(err)
	}
	message, err := runPB(run)
	if err != nil {
		return nil, err
	}
	return &pb.ResolveRunResponse{Run: message}, nil
}

func present(values ...string) bool {
	for _, value := range values {
		if strings.TrimSpace(value) == "" {
			return false
		}
	}
	return true
}

func operatorError(err error) error {
	var failure *domain.OperationError
	if !errors.As(err, &failure) {
		return rpcError(err)
	}
	code := operationCode(failure)
	base := status.New(code, string(failure.Code))
	detail := &errdetails.ErrorInfo{Reason: strings.ToUpper(string(failure.Code)), Domain: rpcDomain}
	if failure.BlockingRunID != "" {
		detail.Metadata = map[string]string{"blocking_run_id": failure.BlockingRunID}
	}
	if result, detailErr := base.WithDetails(detail); detailErr == nil {
		return result.Err()
	}
	return base.Err()
}

func operationCode(failure *domain.OperationError) codes.Code {
	switch {
	case errors.Is(failure, domain.ErrNotFound):
		return codes.NotFound
	case failure.Code == domain.InvalidRequest:
		return codes.InvalidArgument
	case failure.Code == domain.IdempotencyConflict:
		return codes.AlreadyExists
	case failure.Code == domain.StalePreview:
		return codes.Aborted
	default:
		return codes.FailedPrecondition
	}
}
