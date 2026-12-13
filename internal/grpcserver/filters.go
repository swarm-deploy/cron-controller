package grpcserver

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"slices"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/swarm-deploy/cron-controller/internal/artifacts"
	"github.com/swarm-deploy/cron-controller/internal/domain"
	"github.com/swarm-deploy/cron-controller/internal/storage"
	pb "github.com/swarm-deploy/cron-controller/pkg/grpc-api/croncontroller/v1"
)

const (
	defaultPage = 20
	maxPage     = 100
	maxCursor   = 4096
)

func pageSize(size int32) (int, error) {
	switch {
	case size == 0:
		return defaultPage, nil
	case size < 0 || size > maxPage:
		return 0, status.Error(codes.InvalidArgument, "page_size must be between 1 and 100")
	default:
		return int(size), nil
	}
}

func fieldFilter(name, value *string, fieldType string) (*storage.FieldFilter, error) {
	if name == nil && value == nil && fieldType == "" {
		return nil, nil //nolint:nilnil // An absent filter imposes no field restriction.
	}
	if name == nil || value == nil || !artifacts.ValidKey(*name) {
		return nil, status.Error(codes.InvalidArgument, "field_name and field_value must be paired")
	}
	if fieldType == "" {
		fieldType = string(artifacts.String)
	}
	scalar, err := artifacts.Scalar(artifacts.Type(fieldType), *value)
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, "invalid field type or scalar value")
	}
	return &storage.FieldFilter{Name: *name, Type: string(scalar.Type), Value: scalar.Text}, nil
}

func historyFilter(req *pb.ListRunsRequest) (storage.HistoryFilter, error) {
	from, err := bound(req.GetFrom())
	if err != nil {
		return storage.HistoryFilter{}, err
	}
	to, err := bound(req.GetTo())
	if err != nil {
		return storage.HistoryFilter{}, err
	}
	if from != nil && to != nil && from.After(to.Time) {
		return storage.HistoryFilter{}, status.Error(codes.InvalidArgument, "from must not be later than to")
	}
	statuses, sources := unique(req.GetStatuses()), unique(req.GetTriggerSources())
	if !validSelections(statuses, sources) {
		return storage.HistoryFilter{}, status.Error(codes.InvalidArgument, "invalid status or trigger source")
	}
	return storage.HistoryFilter{
		JobID: req.GetJobId(), StackName: req.GetStackName(), ServiceName: req.GetServiceName(),
		Statuses: statuses, Sources: sources, From: from, To: to,
	}, nil
}

func validSelections(statuses, sources []string) bool {
	for _, choice := range statuses {
		switch domain.Status(choice) {
		case domain.Pending, domain.Executing, domain.Succeeded, domain.Failed,
			domain.Interrupted, domain.Unknown, domain.Missed, domain.Skipped:
		default:
			return false
		}
	}
	for _, choice := range sources {
		switch domain.Source(choice) {
		case domain.Scheduler, domain.Manual, domain.Rerun, domain.Controller:
		default:
			return false
		}
	}
	return true
}

func unique(values []string) []string {
	result := slices.Clone(values)
	slices.Sort(result)
	if len(result) == 0 {
		return nil
	}
	return slices.Compact(result)
}

func bound(value *timestamppb.Timestamp) (*domain.Timestamp, error) {
	if value == nil {
		return nil, nil //nolint:nilnil // An absent bound represents an open interval.
	}
	if value.CheckValid() != nil {
		return nil, status.Error(codes.InvalidArgument, "invalid timestamp")
	}
	at := domain.At(value.AsTime())
	return &at, nil
}

type cursor struct {
	// Query binds the cursor to normalized filter values.
	Query string `json:"q"`
	// At is the timestamp used in the page order.
	At time.Time `json:"t"`
	// ID breaks ties between rows with the same timestamp.
	ID string `json:"id"`
}

func queryID(parts ...any) string {
	data, _ := json.Marshal(parts) // Query parts contain only JSON-serializable filter values.
	hash := sha256.Sum256(data)
	return base64.RawURLEncoding.EncodeToString(hash[:])
}

func parseCursor(query, token string) (*storage.Position, error) {
	if token == "" {
		return nil, nil //nolint:nilnil // An absent cursor starts the first page.
	}
	if len(token) > maxCursor {
		return nil, status.Error(codes.InvalidArgument, "invalid cursor")
	}
	data, err := base64.RawURLEncoding.DecodeString(token)
	var value cursor
	if err != nil || json.Unmarshal(data, &value) != nil ||
		value.Query != query || value.ID == "" || value.At.IsZero() || timestamppb.New(value.At).CheckValid() != nil {
		return nil, status.Error(codes.InvalidArgument, "invalid cursor for this query")
	}
	return &storage.Position{At: domain.At(value.At), ID: value.ID}, nil
}

func nextCursor(query string, at domain.Timestamp, id string) string {
	data, _ := json.Marshal(cursor{Query: query, At: at.Time, ID: id})
	return base64.RawURLEncoding.EncodeToString(data)
}

func rpcError(err error) error {
	switch {
	case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
		return status.FromContextError(err).Err()
	case errors.Is(err, storage.ErrNotFound), errors.Is(err, domain.ErrNotFound):
		return status.Error(codes.NotFound, "record not found")
	case errors.Is(err, domain.ErrNotReady):
		return status.Error(codes.Unavailable, "controller is not ready")
	default:
		return status.Error(codes.Internal, "controller operation failed")
	}
}
