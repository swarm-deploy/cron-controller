package domain

import "errors"

// Code is a stable machine-readable outcome.
type Code string

// Validation, admission, and reconciliation outcome codes.
const (
	InvalidSchedule         Code = "invalid_schedule"
	UnsupportedServiceMode  Code = "unsupported_service_mode"
	UnsupportedReplicas     Code = "unsupported_replicas"
	RestartPolicyMustBeNone Code = "restart_policy_must_be_none"
	AutomaticRollback       Code = "automatic_rollback_unsupported"
	ScheduleRemoved         Code = "schedule_removed"
	ServiceRemoved          Code = "service_removed"
	BindingChanged          Code = "binding_changed"
	ScheduleChanged         Code = "schedule_changed"
	PreviousActive          Code = "previous_active"
	PreviousUncertain       Code = "previous_uncertain"
	InterruptedBeforeWrite  Code = "interrupted_before_dispatch"
	StalePreview            Code = "stale_preview"
	InvalidRerun            Code = "invalid_rerun"
	InvalidRequest          Code = "invalid_request"
	IdempotencyConflict     Code = "idempotency_conflict"
	ServiceUnavailable      Code = "service_unavailable"
	UnsafeIdle              Code = "unsafe_idle"
	DispatchRejected        Code = "dispatch_rejected"
	DispatchUncertain       Code = "dispatch_uncertain"
	TaskUncertain           Code = "task_uncertain"
	TaskFailed              Code = "task_failed"
	TaskRejected            Code = "task_rejected"
	TaskShutdown            Code = "task_shutdown"
	Expired                 Code = "schedule_tolerance_expired"
	Resolved                Code = "resolved_by_operator"
	ResolvedAutomatically   Code = "resolved_by_reconciliation"
	UnsafeResolution        Code = "unsafe_resolution"
)

// Stage is the durable point reached in the execution workflow.
type Stage string

// Durable execution stages.
const (
	Preparing   Stage = "preparing"
	Prepare     Stage = "prepare"
	Dispatching Stage = "dispatching"
	Dispatch    Stage = "dispatch"
	Dispatched  Stage = "dispatched"
	Running     Stage = "running"
	Finished    Stage = "finished"
)

// Status is the current run outcome.
type Status string

// Run outcomes.
const (
	Pending     Status = "pending"
	Executing   Status = "running"
	Succeeded   Status = "succeeded"
	Failed      Status = "failed"
	Interrupted Status = "interrupted"
	Unknown     Status = "unknown"
	Missed      Status = "missed"
	Skipped     Status = "skipped"
)

// CollectionStatus is the progress of artifact collection.
type CollectionStatus string

// Task and run artifact collection outcomes.
const (
	CollectionDisabled    CollectionStatus = "disabled"
	CollectionCollected   CollectionStatus = "collected"
	CollectionPartial     CollectionStatus = "partial"
	CollectionUnavailable CollectionStatus = "unavailable"
	CollectionInvalid     CollectionStatus = "invalid_mapping"
	CollectionPending     CollectionStatus = "pending"
	CollectionNotStarted  CollectionStatus = "not_started"
)

// Source identifies a schedule, operator, or background action.
type Source string

// Operation and trigger sources.
const (
	Scheduler  Source = "scheduler"
	Manual     Source = "manual"
	Rerun      Source = "rerun"
	Controller Source = "controller"
)

// Operation errors map to transport-independent admission outcomes.
var (
	ErrConflict      = errors.New("conflict")
	ErrUnprocessable = errors.New("unprocessable")
	ErrNotFound      = errors.New("not found")
	ErrNotReady      = errors.New("controller is not ready")
)

// OperationError carries a stable code and optional slot owner.
type OperationError struct {
	// Kind is the category matched by errors.Is.
	Kind error
	// Code describes the reason for the operation outcome.
	Code Code
	// BlockingRunID identifies a run holding the job slot.
	BlockingRunID string
}

func (e *OperationError) Error() string { return string(e.Code) }

// Unwrap exposes the operation's error category.
func (e *OperationError) Unwrap() error { return e.Kind }
