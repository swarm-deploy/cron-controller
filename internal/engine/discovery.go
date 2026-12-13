package engine

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/docker/docker/api/types/swarm"
	"github.com/google/uuid"

	"github.com/swarm-deploy/cron-controller/internal/artifacts"
	"github.com/swarm-deploy/cron-controller/internal/domain"
	"github.com/swarm-deploy/cron-controller/internal/validator"
)

const stackLabel = "com.docker.stack.namespace"

func (e *Engine) discover(ctx context.Context) error {
	services, err := e.client.ListServices(ctx)
	if err != nil {
		return fmt.Errorf("read full Swarm inventory: %w", err)
	}
	byName := make(map[string]swarm.Service, len(services))
	for _, service := range services {
		name := service.Spec.Name
		if name == "" || service.ID == "" || byName[name].ID != "" {
			return errors.New("inventory contains invalid or duplicate Swarm service identities")
		}
		byName[name] = service
	}
	return e.store.WithinTransaction(ctx, func(ctx context.Context) error {
		return e.applyInventory(ctx, services, byName, e.now())
	})
}

func (e *Engine) applyInventory(
	ctx context.Context, services []swarm.Service, byName map[string]swarm.Service, now time.Time,
) error {
	jobs, readErr := e.store.Jobs(ctx)
	if readErr != nil {
		return readErr
	}
	for _, job := range jobs {
		if err := e.reconcileJob(ctx, job, byName[job.ServiceName], now); err != nil {
			return err
		}
		delete(byName, job.ServiceName)
	}
	for _, service := range services {
		_, labeled := service.Spec.Labels[validator.ScheduleLabel]
		if _, isNew := byName[service.Spec.Name]; isNew && labeled {
			job := domain.Job{
				ID: uuid.NewString(), ClusterID: e.clusterID, ServiceName: service.Spec.Name,
				CreatedAt: domain.At(now), LastSeenAt: domain.At(now),
			}
			if err := e.reconcileJob(ctx, job, service, now); err != nil {
				return err
			}
		}
	}
	return nil
}

func (e *Engine) reconcileJob(ctx context.Context, previous domain.Job, service swarm.Service, now time.Time) error {
	job := previous
	job.UpdatedAt = domain.At(now)
	job.ServiceExists = service.ID != ""
	job.ScheduleExpr, job.Active = service.Spec.Labels[validator.ScheduleLabel]
	job.ScheduleExpr = strings.TrimSpace(job.ScheduleExpr)
	job.EffectiveTZ = "UTC"
	job.SpecError, job.MappingError, job.ObservedVersion = nil, nil, nil

	parsed, code := e.validator.Validate(service)
	if job.Active {
		job.SpecError = optional(code)
		if parsed.Timezone() != "" {
			job.EffectiveTZ = parsed.Timezone()
		}
	}
	if job.ServiceExists {
		job.LastSeenAt = domain.At(now)
		job.ObservedVersion = &service.Version.Index
		if _, _, state := artifacts.Select(service.Spec.Labels, nil, false); state == domain.CollectionInvalid {
			job.MappingError = optional(domain.Code(artifacts.InvalidReason))
		}
		job.CurrentServiceID = &service.ID
		job.StackName = service.Spec.Labels[stackLabel]
	}

	reason := bindingChange(previous, job)
	if !hasValidSchedule(job) {
		job.NextDueAt = nil
	} else if reason != "" || job.NextDueAt == nil {
		job.NextDueAt = atOrNil(parsed.Next(now))
		if job.NextDueAt == nil {
			job.SpecError = optional(domain.InvalidSchedule)
		}
	}

	if previous.CurrentServiceID == nil {
		return e.store.InsertJob(ctx, job)
	}
	if err := e.store.SaveJob(ctx, job); err != nil || reason == "" {
		return err
	}
	return e.auditBindingChange(ctx, previous, job, now, reason)
}

func hasValidSchedule(job domain.Job) bool {
	return job.ServiceExists && job.Active && value(job.SpecError) != domain.InvalidSchedule
}

func unparseableSchedule(code *domain.Code) bool {
	return value(code) == domain.InvalidSchedule
}

func bindingChange(previous, current domain.Job) domain.Code {
	changedID := value(previous.CurrentServiceID) != value(current.CurrentServiceID)
	switch {
	case previous.CurrentServiceID == nil:
		return ""
	case previous.ServiceExists && !current.ServiceExists:
		return domain.ServiceRemoved
	case current.ServiceExists && (!previous.ServiceExists || changedID):
		return domain.BindingChanged
	case previous.Active && !current.Active:
		return domain.ScheduleRemoved
	case previous.Active != current.Active || previous.ScheduleExpr != current.ScheduleExpr ||
		previous.EffectiveTZ != current.EffectiveTZ ||
		unparseableSchedule(previous.SpecError) != unparseableSchedule(current.SpecError):
		return domain.ScheduleChanged
	default:
		return ""
	}
}

func (e *Engine) auditBindingChange(
	ctx context.Context, previous, current domain.Job, now time.Time, reason domain.Code,
) error {
	payload, err := encodeJSON(map[string]string{
		"previous_service_id": value(previous.CurrentServiceID), "current_service_id": value(current.CurrentServiceID),
	})
	if err != nil {
		return err
	}
	event := newAudit(current.ID, "", "schedule_binding_changed", domain.Controller, now)
	reasonText := string(reason)
	event.Reason, event.PayloadJSON = &reasonText, &payload
	if previous.NextDueAt != nil && !previous.NextDueAt.After(now) {
		event.GapFrom, event.GapTo = previous.NextDueAt, atOrNil(now)
	}
	return e.store.InsertAudit(ctx, event)
}
