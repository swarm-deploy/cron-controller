// Package validator checks service compatibility and constructs safe summaries.
package validator

import (
	"github.com/docker/docker/api/types/swarm"

	"github.com/swarm-deploy/cron-controller/internal/domain"
	"github.com/swarm-deploy/cron-controller/internal/schedule"
)

// ScheduleLabel opts a Swarm service into discovery, even when its value is empty.
const ScheduleLabel = "org.swarm-deploy.cron.schedule"

// Validator checks the controller's cron service contract.
type Validator struct{ timezone string }

// New creates a validator using the configured fallback timezone.
func New(timezone string) Validator { return Validator{timezone: timezone} }

// Validate returns the parsed cron schedule and the first contract violation, if any.
func (v Validator) Validate(service swarm.Service) (schedule.Schedule, domain.Code) {
	expr, hasSchedule := service.Spec.Labels[ScheduleLabel]
	if !hasSchedule {
		return schedule.Schedule{}, domain.ScheduleRemoved
	}
	parsed, err := schedule.Parse(expr, v.timezone)
	if err != nil {
		return schedule.Schedule{}, domain.InvalidSchedule
	}
	spec := service.Spec
	switch {
	case spec.Mode.Replicated == nil:
		return parsed, domain.UnsupportedServiceMode
	case spec.Mode.Replicated.Replicas == nil || *spec.Mode.Replicated.Replicas > 1:
		return parsed, domain.UnsupportedReplicas
	case spec.TaskTemplate.RestartPolicy == nil ||
		spec.TaskTemplate.RestartPolicy.Condition != swarm.RestartPolicyConditionNone:
		return parsed, domain.RestartPolicyMustBeNone
	case spec.UpdateConfig != nil && spec.UpdateConfig.FailureAction == swarm.UpdateFailureActionRollback:
		return parsed, domain.AutomaticRollback
	default:
		return parsed, ""
	}
}
