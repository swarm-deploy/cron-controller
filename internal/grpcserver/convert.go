package grpcserver

import (
	"encoding/json"
	"time"

	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/swarm-deploy/cron-controller/internal/artifacts"
	"github.com/swarm-deploy/cron-controller/internal/domain"
	"github.com/swarm-deploy/cron-controller/internal/validator"
	pb "github.com/swarm-deploy/cron-controller/pkg/grpc-api/croncontroller/v1"
)

func value[T any](pointer *T) T {
	if pointer == nil {
		var zero T
		return zero
	}
	return *pointer
}

func timePB(at time.Time) *timestamppb.Timestamp {
	if at.IsZero() {
		return nil
	}
	return timestamppb.New(at)
}

func datePB(at *domain.Timestamp) *timestamppb.Timestamp { return timePB(value(at).Time) }

func summaryPB(summary *validator.SpecSummary) *pb.SpecSummary {
	if summary == nil {
		return nil
	}
	return &pb.SpecSummary{
		ServiceId: summary.ServiceID, ServiceVersion: summary.ServiceVersion, Image: summary.Image,
		ImageDigest: summary.ImageDigest, Mode: summary.Mode, Replicas: summary.Replicas,
		RestartPolicyCondition: summary.RestartPolicyCondition, UpdateFailureAction: summary.UpdateFailureAction,
		Schedule: summary.Schedule, EffectiveTz: summary.EffectiveTZ, RulesSource: summary.RulesSource,
		OutputFields: summary.OutputFields, EnvCount: int64(summary.EnvCount), ArgsCount: int64(summary.ArgsCount),
		MountsCount: int64(summary.MountsCount), SecretsCount: int64(summary.SecretsCount),
		ConfigsCount: int64(summary.ConfigsCount),
	}
}

func runPB(run domain.Run) (*pb.Run, error) {
	var summary *validator.SpecSummary
	if run.SpecSummaryJSON != nil {
		if err := json.Unmarshal([]byte(*run.SpecSummaryJSON), &summary); err != nil {
			return nil, rpcError(err)
		}
	}
	return &pb.Run{
		RunId: run.ID, JobId: run.JobID, ServiceId: run.ServiceID, SpecSummary: summaryPB(summary),
		ScheduleExpr: run.ScheduleExpr, EffectiveTz: run.EffectiveTZ, TriggerSource: string(run.TriggerSource),
		Actor: value(run.Actor), RerunOf: value(run.RerunOf), Stage: string(run.Stage), Status: string(run.Status),
		Reason: string(value(run.Reason)), HoldsSlot: run.HoldsSlot, BlockingRunId: value(run.BlockingRunID),
		CollectionStatus: string(run.CollectionStatus), CollectionReason: value(run.CollectionReason),
		ScheduledAt: datePB(run.ScheduledAt), StartedAt: datePB(run.StartedAt), FinishedAt: datePB(run.FinishedAt),
		CreatedAt: timePB(run.CreatedAt.Time), UpdatedAt: timePB(run.UpdatedAt.Time),
	}, nil
}

func runsPB(runs []domain.Run) ([]*pb.Run, error) {
	result := make([]*pb.Run, 0, len(runs))
	for _, run := range runs {
		message, err := runPB(run)
		if err != nil {
			return nil, err
		}
		result = append(result, message)
	}
	return result, nil
}

func rulesPB(task domain.RunTask) (*pb.RulesSnapshot, error) {
	result := &pb.RulesSnapshot{Source: task.RulesSource}
	if task.RulesJSON != nil {
		var rules artifacts.Rules
		if err := json.Unmarshal([]byte(*task.RulesJSON), &rules); err != nil {
			return nil, rpcError(err)
		}
		result.OutputFields = rules.OutputFields()
	}
	return result, nil
}

func taskPB(task domain.RunTask) (*pb.RunTask, error) {
	rules, err := rulesPB(task)
	if err != nil {
		return nil, err
	}
	var exit *int64
	if task.ExitCode != nil {
		code := int64(*task.ExitCode)
		exit = &code
	}
	return &pb.RunTask{
		TaskId: task.ID, RunId: task.RunID, Slot: int64(task.Slot), DesiredState: task.DesiredState,
		State: task.State, NodeId: task.NodeID, NodeOs: task.NodeOS, NodeArch: task.NodeArch,
		Image: task.Image, ImageDigest: task.ImageDigest, ExitCode: exit, ErrorMessage: value(task.ErrorMessage),
		CreatedAt: timePB(task.CreatedAt.Time), StartedAt: datePB(task.StartedAt), FinishedAt: datePB(task.FinishedAt),
		Rules: rules, CollectionStatus: string(task.CollectionStatus), CollectionReason: value(task.CollectionReason),
		CollectionAttempts: int64(task.CollectionAttempts), NextAttemptAt: datePB(task.NextAttemptAt),
		CollectionDeadline: datePB(task.CollectionDeadline), Tty: value(task.TTY),
	}, nil
}

func artifactPB(artifact domain.Artifact) (*pb.Artifact, error) {
	var fields map[string]artifacts.Value
	if err := json.Unmarshal([]byte(artifact.FieldsJSON), &fields); err != nil {
		return nil, rpcError(err)
	}
	projected := make(map[string]*pb.ArtifactValue, len(fields))
	for key, val := range fields {
		projected[key] = &pb.ArtifactValue{Type: string(val.Type), Value: val.Text}
	}
	return &pb.Artifact{
		ArtifactId: artifact.ID, RunId: artifact.RunID, TaskId: artifact.TaskID,
		ObservedAt: timePB(artifact.ObservedAt.Time), Stream: artifact.Stream,
		Fields: projected, SanitizedSource: artifact.SanitizedSource,
	}, nil
}
