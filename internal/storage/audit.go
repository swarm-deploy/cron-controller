package storage

import (
	"context"

	"github.com/doug-martin/goqu/v9"

	"github.com/swarm-deploy/cron-controller/internal/domain"
)

const auditTable = "audit_events"

// InsertAudit records a durable scheduling, dispatch, or operator decision.
func (s *Store) InsertAudit(ctx context.Context, event domain.AuditEvent) error {
	return s.exec(ctx, dialect.Insert(auditTable).Rows(event).Prepared(true))
}

// AuditByKey finds an operation's durable audit response.
func (s *Store) AuditByKey(ctx context.Context, key string) (domain.AuditEvent, error) {
	var event domain.AuditEvent
	err := s.one(ctx, &event, dialect.From(auditTable).Where(goqu.C("idempotency_key").Eq(key)))
	return event, err
}

// RunAudit retrieves an internal checkpoint for a run.
func (s *Store) RunAudit(ctx context.Context, runID, eventType string) (domain.AuditEvent, error) {
	var event domain.AuditEvent
	err := s.one(ctx, &event, dialect.From(auditTable).Where(goqu.Ex{"run_id": runID, "event_type": eventType}))
	return event, err
}

// JobAudit lists audit events for a job in chronological order.
func (s *Store) JobAudit(ctx context.Context, jobID string) ([]domain.AuditEvent, error) {
	var events []domain.AuditEvent
	err := s.many(ctx, &events, dialect.From(auditTable).Where(goqu.C("job_id").Eq(jobID)).
		Order(goqu.C("created_at_utc").Asc(), goqu.C("event_id").Asc()))
	return events, err
}
