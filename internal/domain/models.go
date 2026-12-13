// Package domain defines the controller state shared by the engine and repositories.
package domain

// Job tracks the schedule and current service incarnation.
type Job struct {
	// ID is the stable job identifier across service incarnations.
	ID string `db:"job_id" json:"job_id"`
	// ClusterID is the owning Swarm cluster.
	ClusterID string `db:"cluster_id" json:"cluster_id"`
	// ServiceName is the swarm service name.
	ServiceName string `db:"service_name" json:"service_name"`
	// StackName is the swarm stack name.
	StackName string `db:"stack_name" json:"stack_name"`
	// CurrentServiceID is the most recently bound service identifier.
	CurrentServiceID *string `db:"current_service_id" json:"current_service_id"`
	// ObservedVersion is the version seen during the latest successful discovery.
	ObservedVersion *uint64 `db:"observed_version" json:"observed_version"`
	// ServiceExists indicates whether the bound service is present.
	ServiceExists bool `db:"service_exists" json:"service_exists"`
	// ScheduleExpr is the cron expression including its optional timezone prefix.
	ScheduleExpr string `db:"schedule_expr" json:"schedule_expr"`
	// EffectiveTZ is the resolved IANA timezone.
	EffectiveTZ string `db:"effective_tz" json:"effective_tz"`
	// NextDueAt is the next saved occurrence.
	NextDueAt *Timestamp `db:"next_due_at_utc" json:"next_due_at_utc"`
	// SpecError is the contract validation error.
	SpecError *Code `db:"spec_error" json:"spec_error"`
	// MappingError is the artifact mapping validation error.
	MappingError *Code `db:"mapping_error" json:"mapping_error"`
	// LastSeenAt is the time of the last successful observation.
	LastSeenAt Timestamp `db:"last_seen_at_utc" json:"last_seen_at_utc"`
	// Active indicates whether the schedule currently participates in scheduling.
	Active bool `db:"active" json:"active"`
	// CreatedAt is the time the job was first discovered.
	CreatedAt Timestamp `db:"created_at_utc" json:"created_at_utc"`
	// UpdatedAt is the time of the last change.
	UpdatedAt Timestamp `db:"updated_at_utc" json:"updated_at_utc"`
}

// Run captures a launch reservation and its durable execution state.
type Run struct {
	// ID is the stable run identifier.
	ID string `db:"run_id" json:"run_id"`
	// JobID is the owning job.
	JobID string `db:"job_id" json:"job_id"`
	// ServiceID is the exact Swarm service incarnation targeted by this run.
	ServiceID string `db:"service_id" json:"service_id"`
	// SpecSummaryJSON is the serialized allowlisted launch specification.
	SpecSummaryJSON *string `db:"spec_summary_json" json:"spec_summary_json"`
	// ScheduleExpr is the schedule snapshot at reservation.
	ScheduleExpr string `db:"schedule_expr" json:"schedule_expr"`
	// EffectiveTZ is the effective timezone at reservation.
	EffectiveTZ string `db:"effective_tz" json:"effective_tz"`
	// TriggerSource is the how the run was requested.
	TriggerSource Source `db:"trigger_source" json:"trigger_source"`
	// Actor is the authenticated requester when applicable.
	Actor *string `db:"actor" json:"actor"`
	// RerunOf is the source run for a rerun.
	RerunOf *string `db:"rerun_of" json:"rerun_of"`
	// IdempotencyKey is the client operation key.
	IdempotencyKey *string `db:"idempotency_key" json:"idempotency_key"`
	// RequestFingerprint is the digest of the operation inputs.
	RequestFingerprint *string `db:"request_fingerprint" json:"request_fingerprint"`
	// ServiceVersionBefore is the optimistic version used for dispatch.
	ServiceVersionBefore *uint64 `db:"service_version_before" json:"service_version_before"`
	// ExpectedForceUpdate is the generation requested at dispatch.
	ExpectedForceUpdate *uint64 `db:"expected_force_update" json:"expected_force_update"`
	// PreviousTaskID is the previous current task excluded from correlation.
	PreviousTaskID *string `db:"previous_task_id" json:"previous_task_id"`
	// Stage is the durable dispatch or execution checkpoint.
	Stage Stage `db:"stage" json:"stage"`
	// ScheduledAt is the scheduled occurrence, if applicable.
	ScheduledAt *Timestamp `db:"scheduled_at_utc" json:"scheduled_at_utc"`
	// StartedAt is the time dispatch was acknowledged or confirmed.
	StartedAt *Timestamp `db:"started_at_utc" json:"started_at_utc"`
	// FinishedAt is the time a terminal outcome was recorded.
	FinishedAt *Timestamp `db:"finished_at_utc" json:"finished_at_utc"`
	// Status is the current run outcome.
	Status Status `db:"status" json:"status"`
	// EverUnknown records whether this run has already entered the unknown state.
	EverUnknown bool `db:"ever_unknown" json:"ever_unknown,omitempty"`
	// HoldsSlot indicates whether this run owns the job's execution slot.
	HoldsSlot bool `db:"holds_slot" json:"holds_slot"`
	// Reason is the machine-readable outcome reason.
	Reason *Code `db:"reason" json:"reason"`
	// BlockingRunID is the run holding the slot when this occurrence was skipped.
	BlockingRunID *string `db:"blocking_run_id" json:"blocking_run_id"`
	// CollectionStatus is the artifact processing state.
	CollectionStatus CollectionStatus `db:"collection_status" json:"collection_status"`
	// CollectionReason is the machine-readable artifact processing reason.
	CollectionReason *string `db:"collection_reason" json:"collection_reason"`
	// CreatedAt is the time the reservation or historical record was created.
	CreatedAt Timestamp `db:"created_at_utc" json:"created_at_utc"`
	// UpdatedAt is the time of the last change.
	UpdatedAt Timestamp `db:"updated_at_utc" json:"updated_at_utc"`
}

// EventAt returns the run's scheduled occurrence time when present, otherwise its creation time.
func (r Run) EventAt() Timestamp {
	if r.ScheduledAt != nil {
		return *r.ScheduledAt
	}
	return r.CreatedAt
}

// RunTask stores the safe observations of one confirmed Swarm task.
type RunTask struct {
	// ID is the swarm task identifier.
	ID string `db:"task_id" json:"task_id"`
	// RunID is the run that owns the task.
	RunID string `db:"run_id" json:"run_id"`
	// Slot is the replicated Swarm slot.
	Slot int `db:"slot" json:"slot"`
	// DesiredState is the last observed desired task state.
	DesiredState string `db:"desired_state" json:"desired_state"`
	// State is the last observed actual task state.
	State string `db:"state" json:"state"`
	// NodeID is the assigned worker identifier.
	NodeID string `db:"node_id" json:"node_id"`
	// NodeOS is the assigned worker operating system.
	NodeOS string `db:"node_os" json:"node_os"`
	// NodeArch is the assigned worker architecture.
	NodeArch string `db:"node_arch" json:"node_arch"`
	// TTY reports whether the task uses a raw terminal log stream, if known.
	TTY *bool `db:"tty" json:"tty"`
	// Image is the normalized image reference.
	Image string `db:"image" json:"image"`
	// ImageDigest is the content digest when present.
	ImageDigest string `db:"image_digest" json:"image_digest"`
	// ExitCode is the observed container exit code when available.
	ExitCode *int `db:"exit_code" json:"exit_code"`
	// ErrorMessage is the sanitized machine-readable task error when available.
	ErrorMessage *string `db:"error_message" json:"error_message"`
	// CreatedAt is the swarm task creation time.
	CreatedAt Timestamp `db:"created_at_utc" json:"created_at_utc"`
	// StartedAt is the earliest confirmed running observation.
	StartedAt *Timestamp `db:"started_at_utc" json:"started_at_utc"`
	// FinishedAt is the observed task termination time.
	FinishedAt *Timestamp `db:"finished_at_utc" json:"finished_at_utc"`
	// RulesSource is the source of artifact rules.
	RulesSource string `db:"rules_source" json:"rules_source"`
	// RulesJSON is the serialized artifact rules.
	RulesJSON *string `db:"rules_json" json:"rules_json"`
	// CollectionStatus is the task artifact processing state.
	CollectionStatus CollectionStatus `db:"collection_status" json:"collection_status"`
	// CollectionReason is the machine-readable artifact processing reason.
	CollectionReason *string `db:"collection_reason" json:"collection_reason"`
	// CollectionAttempts is the number of artifact collection attempts.
	CollectionAttempts int `db:"collection_attempts" json:"collection_attempts"`
	// NextAttemptAt is the next eligible collection retry.
	NextAttemptAt *Timestamp `db:"next_attempt_at_utc" json:"next_attempt_at_utc"`
	// CollectionDeadline is the artifact collection deadline.
	CollectionDeadline *Timestamp `db:"collection_deadline_utc" json:"collection_deadline_utc"`
}

// AuditEvent records a scheduling or operator decision.
type AuditEvent struct {
	// ID is the stable event identifier.
	ID string `db:"event_id" json:"event_id"`
	// JobID is the related job, if present.
	JobID *string `db:"job_id" json:"job_id"`
	// RunID is the related run, if present.
	RunID *string `db:"run_id" json:"run_id"`
	// Type is the kind of recorded decision.
	Type string `db:"event_type" json:"event_type"`
	// Actor is the authenticated requester when applicable.
	Actor *string `db:"actor" json:"actor"`
	// Source is the origin of the decision.
	Source Source `db:"source" json:"source"`
	// Reason records the decision code or operator justification.
	Reason *string `db:"reason" json:"reason"`
	// IdempotencyKey is the client key used to replay the outcome.
	IdempotencyKey *string `db:"idempotency_key" json:"idempotency_key"`
	// RequestFingerprint is the digest of the operation inputs.
	RequestFingerprint *string `db:"request_fingerprint" json:"request_fingerprint"`
	// ResultID is the stable result identifier.
	ResultID *string `db:"result_id" json:"result_id"`
	// PayloadJSON is the structured decision details.
	PayloadJSON *string `db:"payload_json" json:"payload_json"`
	// GapFrom is the first omitted occurrence or start of discontinued schedule.
	GapFrom *Timestamp `db:"gap_from_utc" json:"gap_from_utc"`
	// GapTo is the last omitted occurrence or end of discontinued schedule.
	GapTo *Timestamp `db:"gap_to_utc" json:"gap_to_utc"`
	// GapCount is the count of omitted occurrences when known.
	GapCount *int `db:"gap_count" json:"gap_count"`
	// CreatedAt is the event timestamp.
	CreatedAt Timestamp `db:"created_at_utc" json:"created_at_utc"`
}
