package grpcserver

import (
	"context"
	"strings"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/swarm-deploy/cron-controller/internal/domain"
	"github.com/swarm-deploy/cron-controller/internal/storage"
	pb "github.com/swarm-deploy/cron-controller/pkg/grpc-api/croncontroller/v1"
)

const serviceArtifactPage = 5

// ListServiceRuns returns one service's runs with a bounded first artifact page per run.
func (s *Server) ListServiceRuns(
	ctx context.Context, req *pb.ListServiceRunsRequest,
) (*pb.ListServiceRunsResponse, error) {
	name := strings.TrimSpace(req.GetServiceName())
	if name == "" {
		return nil, status.Error(codes.InvalidArgument, "service_name is required")
	}
	filter := storage.HistoryFilter{ServiceName: name, StackName: req.GetStackName()}
	query := queryID("service_runs", filter)
	position, err := parseCursor(query, req.GetCursor())
	if err != nil {
		return nil, err
	}
	runs, err := s.store.History(ctx, filter, nil, position, defaultPage+1)
	if err != nil {
		return nil, rpcError(err)
	}
	response := &pb.ListServiceRunsResponse{LastReconcileAt: timePB(s.engine.LastReconcile())}
	if len(runs) > defaultPage {
		last := runs[defaultPage-1]
		response.NextCursor = nextCursor(query, last.EventAt(), last.ID)
		runs = runs[:defaultPage]
	}
	response.Runs, err = s.serviceRunArtifacts(ctx, runs)
	if err != nil {
		return nil, err
	}
	gaps, err := s.store.ScheduleGaps(ctx, filter)
	if err != nil {
		return nil, rpcError(err)
	}
	for _, gap := range gaps {
		entry, _ := gapPB(gap, filter)
		response.ScheduleGaps = append(response.ScheduleGaps, entry)
	}
	return response, nil
}

func (s *Server) serviceRunArtifacts(ctx context.Context, runs []domain.Run) ([]*pb.RunWithArtifacts, error) {
	ids := make([]string, len(runs))
	for i, run := range runs {
		ids[i] = run.ID
	}
	pages, err := s.store.FirstArtifactsByRun(ctx, ids, serviceArtifactPage+1)
	if err != nil {
		return nil, rpcError(err)
	}
	result := make([]*pb.RunWithArtifacts, 0, len(runs))
	for _, run := range runs {
		data, runErr := runPB(run)
		if runErr != nil {
			return nil, runErr
		}
		item := &pb.RunWithArtifacts{Run: data}
		page := pages[run.ID]
		if len(page) > serviceArtifactPage {
			last := page[serviceArtifactPage-1]
			item.ArtifactsNextCursor = nextCursor(queryID("artifacts", run.ID, nil), last.ObservedAt, last.ID)
			page = page[:serviceArtifactPage]
		}
		for _, artifact := range page {
			projection, projectionErr := artifactPB(artifact)
			if projectionErr != nil {
				return nil, projectionErr
			}
			item.Artifacts = append(item.Artifacts, projection)
		}
		result = append(result, item)
	}
	return result, nil
}
