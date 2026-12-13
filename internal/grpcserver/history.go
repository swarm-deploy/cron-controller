package grpcserver

import (
	"context"
	"time"

	"github.com/swarm-deploy/cron-controller/internal/domain"
	"github.com/swarm-deploy/cron-controller/internal/storage"
	pb "github.com/swarm-deploy/cron-controller/pkg/grpc-api/croncontroller/v1"
)

// ListRuns returns filtered history and pre-artifact observation coverage.
func (s *Server) ListRuns(ctx context.Context, req *pb.ListRunsRequest) (*pb.ListRunsResponse, error) {
	filter, err := historyFilter(req)
	if err != nil {
		return nil, err
	}
	field, err := fieldFilter(req.FieldName, req.FieldValue, req.GetFieldType())
	if err != nil {
		return nil, err
	}
	size, err := pageSize(req.GetPageSize())
	if err != nil {
		return nil, err
	}
	query := queryID("runs", filter, field)
	position, err := parseCursor(query, req.GetCursor())
	if err != nil {
		return nil, err
	}
	runs, err := s.store.History(ctx, filter, field, position, size+1)
	if err != nil {
		return nil, rpcError(err)
	}
	response, err := s.historyCoverage(ctx, filter)
	if err != nil {
		return nil, rpcError(err)
	}
	if len(runs) > size {
		last := runs[size-1]
		response.NextCursor = nextCursor(query, last.CreatedAt, last.ID)
		runs = runs[:size]
	}
	response.Runs, err = runsPB(runs)
	if err != nil {
		return nil, err
	}
	return response, nil
}

func (s *Server) historyCoverage(ctx context.Context, filter storage.HistoryFilter) (*pb.ListRunsResponse, error) {
	coverage, err := s.store.HistoryCoverage(ctx, filter)
	if err != nil {
		return nil, err
	}
	gaps, err := s.store.ScheduleGaps(ctx, filter)
	if err != nil {
		return nil, err
	}
	last := value(coverage.LastIncompleteAt).Time
	response := &pb.ListRunsResponse{LastReconcileAt: timePB(s.engine.LastReconcile())}
	for _, gap := range gaps {
		entry, end := gapPB(gap, filter)
		response.ScheduleGaps = append(response.ScheduleGaps, entry)
		if end.After(last) {
			last = end
		}
	}
	response.Coverage = &pb.Coverage{
		IncompleteObservations: coverage.IncompleteObservations, UnmappedJobs: coverage.UnmappedJobs,
		PendingCollections: coverage.PendingCollections, LastIncompleteAt: timePB(last),
	}
	return response, nil
}

func gapPB(gap domain.AuditEvent, filter storage.HistoryFilter) (*pb.ScheduleGap, time.Time) {
	from, to := gap.GapFrom.Time, gap.GapTo.Time
	var count *int64
	if gap.GapCount != nil {
		value := int64(*gap.GapCount)
		count = &value
	}
	if filter.From != nil && from.Before(filter.From.Time) {
		from, count = filter.From.Time, nil
	}
	if filter.To != nil && !to.Before(filter.To.Time) {
		to, count = filter.To.Time, nil
	}
	reason := value(gap.Reason)
	if reason == "" {
		reason = gap.Type
	}
	return &pb.ScheduleGap{
		JobId: value(gap.JobID), From: timePB(from), To: timePB(to), Count: count, Reason: reason,
	}, to
}
