package engine

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/containerd/errdefs"
	"github.com/docker/docker/api/types/swarm"

	"github.com/swarm-deploy/cron-controller/internal/domain"
)

const slotOne = 1

var errUnstableService = errors.New("service changed during Swarm observation")

type observation struct {
	service swarm.Service
	tasks   []swarm.Task
	nodes   map[string]swarm.Node
	deleted bool
}

// observe brackets the task and worker reads with optimistic service-version checks.
func (e *Engine) observe(
	ctx context.Context, id string, allowDeleted bool, saved []domain.RunTask,
) (observation, error) {
	ctx, cancel := context.WithTimeout(ctx, e.observeTimeout())
	defer cancel()
	before, err := e.client.InspectService(ctx, id)
	deleted := allowDeleted && errdefs.IsNotFound(err)
	if err != nil && !deleted {
		return observation{}, fmt.Errorf("inspect service before reading tasks: %w", err)
	}
	tasks, err := e.client.ListTasks(ctx, id)
	if err != nil {
		return observation{}, fmt.Errorf("observe service tasks: %w", err)
	}
	nodes := e.observeNodes(ctx, tasks, saved)
	after, err := e.client.InspectService(ctx, id)
	if deleted && errdefs.IsNotFound(err) {
		return observation{tasks: tasks, nodes: nodes, deleted: true}, nil
	}
	if err != nil {
		return observation{}, fmt.Errorf("inspect service after reading tasks: %w", err)
	}
	if deleted || !sameService(before, after, id) {
		return observation{}, errUnstableService
	}
	return observation{service: after, tasks: tasks, nodes: nodes}, nil
}

func (e *Engine) observeNodes(ctx context.Context, tasks []swarm.Task, saved []domain.RunTask) map[string]swarm.Node {
	nodes := make(map[string]swarm.Node)
	inspect := func(id string) {
		if _, seen := nodes[id]; id == "" || seen {
			return
		}
		if ctx.Err() != nil {
			nodes[id] = swarm.Node{}
			return
		}
		node, err := e.client.InspectNode(ctx, id)
		if err != nil || node.ID != id {
			nodes[id] = swarm.Node{}
			return
		}
		nodes[id] = node
	}
	for _, task := range tasks {
		inspect(task.NodeID)
	}
	for _, task := range saved {
		inspect(task.NodeID)
	}
	return nodes
}

func (o observation) failedNodeRead(saved []domain.RunTask) bool {
	for _, task := range o.tasks {
		if task.NodeID != "" && o.nodes[task.NodeID].ID == "" && !o.isConfirmedPreviousGeneration(task) {
			return true
		}
	}
	for _, task := range saved {
		if task.NodeID != "" && o.nodes[task.NodeID].ID == "" && !o.hasConfirmedPreviousLiveTask(task.ID) {
			return true
		}
	}
	return false
}

func (o observation) hasConfirmedPreviousLiveTask(id string) bool {
	for _, task := range o.tasks {
		if task.ID == id {
			return o.isConfirmedPreviousGeneration(task)
		}
	}
	return false
}

func (o observation) idle() (string, bool) {
	if o.deleted || !o.allTerminal(o.service.ID, nil) {
		return "", false
	}
	replicas := o.service.Spec.Mode.Replicated
	if replicas == nil || replicas.Replicas == nil || *replicas.Replicas > 1 {
		return "", false
	}
	if *replicas.Replicas == 0 {
		return "", true
	}

	latest, unique := latestTask(o.tasks)
	if !unique || latest.Slot != slotOne || o.nodes[latest.NodeID].Spec.Availability == swarm.NodeAvailabilityDrain {
		return "", false
	}
	template := o.service.Spec.TaskTemplate
	want, err := fingerprint("", template)
	if err != nil {
		return "", false
	}
	got, err := fingerprint("", latest.Spec)
	return latest.ID, err == nil && got == want
}

func (o observation) allTerminal(serviceID string, saved []domain.RunTask) bool {
	seen, ok := o.allLiveTerminal(serviceID)
	if !ok {
		return false
	}
	for _, task := range saved {
		if _, present := seen[task.ID]; !present && !o.savedTerminal(task) {
			return false
		}
	}
	return true
}

func (o observation) allLiveTerminal(serviceID string) (map[string]struct{}, bool) {
	if !settled(o.service.UpdateStatus) {
		return nil, false
	}
	seen := make(map[string]struct{}, len(o.tasks))
	for _, task := range o.tasks {
		if task.ServiceID != serviceID || !terminalEvidence(task) || !o.taskNodeSafe(task) {
			return nil, false
		}
		if _, duplicate := seen[task.ID]; duplicate {
			return nil, false
		}
		seen[task.ID] = struct{}{}
	}
	return seen, true
}

func (o observation) taskNodeSafe(task swarm.Task) bool {
	return o.reachable(task) || o.isConfirmedPreviousGeneration(task)
}

func (o observation) isConfirmedPreviousGeneration(task swarm.Task) bool {
	return !o.deleted && task.Spec.ForceUpdate < o.service.Spec.TaskTemplate.ForceUpdate &&
		confirmedExitedEvidence(task)
}

func confirmedExitedEvidence(task swarm.Task) bool {
	if !terminalEvidence(task) {
		return false
	}
	switch task.Status.State {
	case swarm.TaskStateComplete:
		return task.Status.ContainerStatus == nil || task.Status.ContainerStatus.ExitCode == 0
	case swarm.TaskStateFailed:
		return true
	case swarm.TaskStateRejected:
		return task.Status.ContainerStatus == nil || task.Status.ContainerStatus.ContainerID == ""
	case swarm.TaskStateNew, swarm.TaskStateAllocated, swarm.TaskStatePending,
		swarm.TaskStateAssigned, swarm.TaskStateAccepted, swarm.TaskStatePreparing,
		swarm.TaskStateReady, swarm.TaskStateStarting, swarm.TaskStateRunning,
		swarm.TaskStateShutdown, swarm.TaskStateRemove, swarm.TaskStateOrphaned:
		return false
	default:
		return false
	}
}

func (o observation) reachable(task swarm.Task) bool {
	if task.NodeID == "" {
		return task.Status.State == swarm.TaskStateRejected && task.Status.ContainerStatus == nil
	}
	return o.nodes[task.NodeID].Status.State == swarm.NodeStateReady
}

func (o observation) savedTerminal(task domain.RunTask) bool {
	if task.FinishedAt == nil || !terminalState(swarm.TaskState(task.State)) {
		return false
	}
	if task.NodeID == "" {
		return task.State == string(swarm.TaskStateRejected)
	}
	return o.nodes[task.NodeID].Status.State == swarm.NodeStateReady
}

func terminalEvidence(task swarm.Task) bool {
	if task.ID == "" || task.CreatedAt.IsZero() || task.Status.Timestamp.Before(task.CreatedAt) ||
		!terminalState(task.Status.State) {
		return false
	}
	if task.DesiredState == swarm.TaskStateShutdown {
		return true
	}
	return task.DesiredState == swarm.TaskStateRunning && task.Status.State != swarm.TaskStateShutdown
}

func terminalState(state swarm.TaskState) bool {
	return state == swarm.TaskStateComplete || state == swarm.TaskStateFailed ||
		state == swarm.TaskStateRejected || state == swarm.TaskStateShutdown
}

func settled(status *swarm.UpdateStatus) bool {
	if status == nil {
		return true
	}
	// A paused Swarm updater stops scheduling tasks. The task inventory still
	// has to prove that the slot has no active or pending work.
	return status.State == swarm.UpdateStateCompleted || status.State == swarm.UpdateStateRollbackCompleted ||
		status.State == swarm.UpdateStatePaused || status.State == swarm.UpdateStateRollbackPaused
}

func unsettledObservation(status *swarm.UpdateStatus, confirmed int) bool {
	if settled(status) {
		return false
	}
	return status.State != swarm.UpdateStateUpdating || confirmed == 0
}

func latestTask(tasks []swarm.Task) (swarm.Task, bool) {
	var latest swarm.Task
	unique := false
	for _, task := range tasks {
		switch {
		case latest.ID == "" || task.CreatedAt.After(latest.CreatedAt):
			latest, unique = task, true
		case task.CreatedAt.Equal(latest.CreatedAt):
			unique = false
		}
	}
	return latest, unique
}

func fingerprint(salt string, spec swarm.TaskSpec) (string, error) {
	// Service inspect reports the container runtime explicitly. Task responses
	// can omit it even when the task was created from that same template.
	if spec.ContainerSpec != nil && spec.Runtime == "" {
		spec.Runtime = swarm.RuntimeContainer
	}
	return digestJSON(struct {
		// Salt scopes the fingerprint to its comparison context.
		Salt string `json:"salt"`
		// Spec is the task template being compared.
		Spec swarm.TaskSpec `json:"spec"`
	}{salt, spec})
}

func digestJSON(data any) (string, error) {
	body, err := json.Marshal(data)
	if err != nil {
		return "", fmt.Errorf("encode fingerprint inputs: %w", err)
	}
	sum := sha256.Sum256(body)
	return hex.EncodeToString(sum[:]), nil
}

func encodeJSON(data any) (string, error) {
	body, err := json.Marshal(data)
	if err != nil {
		return "", fmt.Errorf("encode persisted JSON: %w", err)
	}
	return string(body), nil
}
