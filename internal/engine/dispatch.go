package engine

import (
	"context"
	"errors"
	"math"
	"slices"
	"strings"
	"sync/atomic"

	"github.com/docker/docker/api/types/swarm"

	"github.com/swarm-deploy/cron-controller/internal/artifacts"
	"github.com/swarm-deploy/cron-controller/internal/docker"
	"github.com/swarm-deploy/cron-controller/internal/domain"
	"github.com/swarm-deploy/cron-controller/internal/validator"
)

const dispatchEvent = "dispatch_intent"

type dispatchIntent struct {
	// Template fingerprints the dispatched task template.
	Template string `json:"template_fingerprint"`
	// PriorTasks excludes tasks that existed before dispatch.
	PriorTasks []string `json:"prior_task_ids"`
	// RulesSource records how the launch selected artifact rules.
	RulesSource string `json:"rules_source,omitempty"`
	// RulesJSON contains the validated service rules when available.
	RulesJSON *string `json:"rules_json,omitempty"`
	// CollectionStatus initializes collection on confirmed tasks.
	CollectionStatus domain.CollectionStatus `json:"collection_status,omitempty"`
	// CollectionReason contains a safe diagnostic for invalid service rules.
	CollectionReason *string `json:"collection_reason,omitempty"`
}

func (e *Engine) dispatch(
	ctx context.Context, job domain.Job, run domain.Run, expectedVersion *uint64, obsFailed *atomic.Bool,
) (domain.Run, error) {
	observed, previous, code := e.prepare(ctx, job, run, expectedVersion, obsFailed)
	if code != "" {
		status := domain.Failed
		if run.ScheduledAt != nil && isSpecIncompatibility(code) {
			status = domain.Skipped
		}
		e.finish(&run, domain.Prepare, status, code)
		noCollection(&run, code)
		result, err := e.persistLaunchResult(ctx, run)
		if err == nil && status == domain.Skipped && e.options.Metrics != nil {
			e.options.Metrics.Skipped(string(code))
		}
		return result, err
	}
	if run.ScheduledAt != nil && e.now().Sub(run.ScheduledAt.Time) >= dueTolerance {
		return e.expirePreparation(ctx, run)
	}

	service := observed.service
	update, err := e.recordIntent(ctx, &run, service, observed.tasks, previous)
	if err != nil {
		return domain.Run{}, err
	}
	if run.ScheduledAt != nil && e.now().Sub(run.ScheduledAt.Time) >= dueTolerance {
		return e.expirePreparation(ctx, run)
	}

	return e.applyUpdate(ctx, run, service.Version, update)
}

func (e *Engine) prepare(
	ctx context.Context, job domain.Job, run domain.Run, expectedVersion *uint64, obsFailed *atomic.Bool,
) (observation, string, domain.Code) {
	observed, err := e.observe(ctx, run.ServiceID, false, nil)
	if err != nil {
		if obsFailed != nil {
			obsFailed.Store(true)
		}
		if errors.Is(err, errUnstableService) {
			return observation{}, "", domain.StalePreview
		}
		return observation{}, "", domain.ServiceUnavailable
	}
	if obsFailed != nil && observed.failedNodeRead(nil) {
		obsFailed.Store(true)
	}
	service := observed.service
	if !matchesJob(service, job) || (expectedVersion != nil && service.Version.Index != *expectedVersion) {
		return observation{}, "", domain.StalePreview
	}
	parsed, code := e.validator.Validate(service)
	if code != "" {
		return observation{}, "", code
	}
	if run.ScheduledAt != nil && (job.ScheduleExpr != serviceExpression(service) || job.EffectiveTZ != parsed.Timezone()) {
		return observation{}, "", domain.ScheduleChanged
	}
	previous, safe := observed.idle()
	if !safe || service.Spec.TaskTemplate.ForceUpdate >= math.MaxInt64 || service.Version.Index > math.MaxInt64 {
		return observation{}, "", domain.UnsafeIdle
	}
	return observed, previous, ""
}

func isSpecIncompatibility(code domain.Code) bool {
	switch code { //nolint:exhaustive // Only validator contract violations classify as spec incompatibility.
	case domain.UnsupportedServiceMode, domain.UnsupportedReplicas, domain.RestartPolicyMustBeNone,
		domain.AutomaticRollback, domain.InvalidSchedule, domain.ScheduleRemoved:
		return true
	default:
		return false
	}
}

func (e *Engine) recordIntent(
	ctx context.Context, run *domain.Run, service swarm.Service, tasks []swarm.Task, previous string,
) (swarm.ServiceSpec, error) {
	spec := service.Spec
	replicated := *spec.Mode.Replicated
	replicas := uint64(slotOne)
	replicated.Replicas = &replicas
	spec.Mode.Replicated = &replicated
	spec.TaskTemplate.ForceUpdate++

	parsed, _ := e.validator.Validate(service) // prepare already validated this exact snapshot.
	summary, err := encodeJSON(validator.Summary(service, serviceExpression(service), parsed.Timezone()))
	if err != nil {
		return swarm.ServiceSpec{}, err
	}
	template, err := fingerprint(run.ID, spec.TaskTemplate)
	if err != nil {
		return swarm.ServiceSpec{}, err
	}
	payload, err := encodeJSON(newDispatchIntent(template, tasks, service.Spec.Labels))
	if err != nil {
		return swarm.ServiceSpec{}, err
	}

	run.SpecSummaryJSON, run.PreviousTaskID = &summary, optional(previous)
	run.ServiceVersionBefore, run.ExpectedForceUpdate = &service.Version.Index, &spec.TaskTemplate.ForceUpdate
	run.ScheduleExpr, run.EffectiveTZ = serviceExpression(service), parsed.Timezone()
	e.updateState(run, domain.Dispatching, domain.Pending, "")
	event := newAudit(run.JobID, run.ID, dispatchEvent, run.TriggerSource, run.UpdatedAt.Time)
	event.PayloadJSON = &payload
	err = e.store.WithinTransaction(ctx, func(ctx context.Context) error {
		if saveErr := e.store.SaveRun(ctx, *run); saveErr != nil {
			return saveErr
		}
		return e.store.InsertAudit(ctx, event)
	})
	return spec, err
}

func newDispatchIntent(template string, tasks []swarm.Task, labels map[string]string) dispatchIntent {
	source, rules, state := artifacts.Select(labels, nil, false)
	intent := dispatchIntent{Template: template, PriorTasks: taskIDs(tasks), RulesSource: source, CollectionStatus: state}
	switch {
	case source == artifacts.Service && state == domain.CollectionPending:
		snapshot := rules.Snapshot()
		intent.RulesJSON = &snapshot
	case state == domain.CollectionInvalid:
		intent.CollectionReason = optional(artifacts.InvalidReason)
	}
	return intent
}

func taskIDs(tasks []swarm.Task) []string {
	ids := make([]string, 0, len(tasks))
	for _, task := range tasks {
		ids = append(ids, task.ID)
	}
	slices.Sort(ids)
	return ids
}

func serviceExpression(service swarm.Service) string {
	return strings.TrimSpace(service.Spec.Labels[validator.ScheduleLabel])
}

func (e *Engine) expirePreparation(ctx context.Context, run domain.Run) (domain.Run, error) {
	e.finish(&run, domain.Prepare, domain.Missed, domain.Expired)
	noCollection(&run, domain.Expired)
	return e.persistLaunchResult(ctx, run)
}

func (e *Engine) applyUpdate(
	ctx context.Context, run domain.Run, version swarm.Version, spec swarm.ServiceSpec,
) (domain.Run, error) {
	err := e.client.UpdateService(ctx, run.ServiceID, version, spec)
	switch {
	case err == nil:
		e.updateState(&run, domain.Dispatched, domain.Pending, "")
		run.StartedAt = &run.UpdatedAt
	case docker.IsUpdateRejected(err):
		e.finish(&run, domain.Dispatch, domain.Failed, domain.DispatchRejected)
		noCollection(&run, domain.DispatchRejected)
	default:
		e.updateState(&run, domain.Dispatching, domain.Unknown, domain.DispatchUncertain)
	}
	firstUnknown := run.Status == domain.Unknown && !run.EverUnknown
	run.EverUnknown = run.EverUnknown || firstUnknown
	result, persistErr := e.persistLaunchResult(ctx, run)
	if persistErr == nil && firstUnknown {
		e.reportUnknown(ctx, result)
	}
	return result, persistErr
}

func (e *Engine) persistLaunchResult(ctx context.Context, run domain.Run) (domain.Run, error) {
	writeCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), persistLimit)
	defer cancel()
	err := e.store.WithinTransaction(writeCtx, func(ctx context.Context) error {
		if err := e.store.SaveRun(ctx, run); err != nil {
			return err
		}
		return e.saveStartReceipt(ctx, run)
	})
	return run, err
}

func (e *Engine) reportUnknown(ctx context.Context, run domain.Run) {
	e.unknown.Add(1)
	if e.options.Metrics != nil {
		e.options.Metrics.Unknown()
	}
	e.options.Logger.ErrorContext(ctx, "run outcome uncertain", "run_id", run.ID, "reason", value(run.Reason))
}
