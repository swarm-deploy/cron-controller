package engine

import (
	"slices"

	"github.com/docker/docker/api/types/swarm"

	"github.com/swarm-deploy/cron-controller/internal/artifacts"
	"github.com/swarm-deploy/cron-controller/internal/domain"
	"github.com/swarm-deploy/cron-controller/internal/validator"
)

func buildRunTasks(
	runID string, observed observation, saved []domain.RunTask, confirmed []swarm.Task, intent dispatchIntent,
) []domain.RunTask {
	tasks := make([]domain.RunTask, 0, len(confirmed))
	for _, task := range confirmed {
		var record domain.RunTask
		if i := slices.IndexFunc(saved, func(prior domain.RunTask) bool { return prior.ID == task.ID }); i >= 0 {
			record = saved[i]
			if contradictsHistory([]domain.RunTask{record}, []swarm.Task{task}) {
				continue
			}
		} else {
			record = newTaskRecord(runID, task, intent)
		}
		updateTaskRecord(&record, observed, task)
		tasks = append(tasks, record)
	}
	return tasks
}

func newTaskRecord(runID string, task swarm.Task, intent dispatchIntent) domain.RunTask {
	record := domain.RunTask{
		ID: task.ID, RunID: runID, Slot: task.Slot, CreatedAt: domain.At(task.CreatedAt),
		RulesSource: artifacts.Unknown, CollectionStatus: domain.CollectionPending,
	}
	if intent.RulesSource != "" {
		record.RulesSource, record.RulesJSON = intent.RulesSource, intent.RulesJSON
		record.CollectionStatus, record.CollectionReason = intent.CollectionStatus, intent.CollectionReason
	}
	if task.Spec.ContainerSpec != nil {
		record.TTY = &task.Spec.ContainerSpec.TTY
		record.Image, record.ImageDigest = validator.Image(task.Spec.ContainerSpec.Image)
	}
	return record
}

func updateTaskRecord(record *domain.RunTask, observed observation, task swarm.Task) {
	record.State, record.DesiredState = string(task.Status.State), string(task.DesiredState)
	record.NodeID = task.NodeID
	if task.Spec.ContainerSpec != nil {
		record.TTY = &task.Spec.ContainerSpec.TTY
	}
	node := observed.nodes[task.NodeID]
	if node.ID != "" {
		record.NodeOS, record.NodeArch = node.Description.Platform.OS, node.Description.Platform.Architecture
	}
	if record.StartedAt == nil && task.Status.State == swarm.TaskStateRunning && observed.reachable(task) &&
		!task.Status.Timestamp.Before(task.CreatedAt) {
		record.StartedAt = atOrNil(task.Status.Timestamp)
	}
	if !terminalEvidence(task) || !observed.reachable(task) {
		return
	}
	record.FinishedAt = atOrNil(task.Status.Timestamp)
	container := task.Status.ContainerStatus
	if container != nil && container.ContainerID != "" {
		record.ExitCode = &container.ExitCode
	}
	if task.Status.State == swarm.TaskStateRejected && record.StartedAt == nil &&
		(container == nil || container.ContainerID == "") {
		record.CollectionStatus = domain.CollectionNotStarted
		reason := string(domain.TaskRejected)
		record.CollectionReason = &reason
	}
	state := task.Status.State
	if state == swarm.TaskStateFailed || state == swarm.TaskStateRejected || state == swarm.TaskStateShutdown {
		code := string(state)
		record.ErrorMessage = &code
	}
}
