// Package engine coordinates discovery, launch reservations, and Swarm recovery.
package engine

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"github.com/docker/docker/api/types/swarm"
	"github.com/google/uuid"

	"github.com/swarm-deploy/cron-controller/internal/docker"
	"github.com/swarm-deploy/cron-controller/internal/domain"
	"github.com/swarm-deploy/cron-controller/internal/metrics"
	"github.com/swarm-deploy/cron-controller/internal/storage"
	"github.com/swarm-deploy/cron-controller/internal/validator"
)

const (
	dueTolerance      = time.Minute
	maxMissed         = 60
	retentionInterval = 24 * time.Hour
	persistLimit      = 5 * time.Second
)

// Options supplies scheduler policy and runtime dependencies.
type Options struct {
	// Timezone is the scheduler's configured timezone override.
	Timezone string
	// RetentionDays sets the history retention window.
	RetentionDays int
	// DiscoveryInterval sets the full Swarm inventory interval.
	DiscoveryInterval time.Duration
	// PollInterval sets the task reconciliation and due check interval.
	PollInterval time.Duration
	// Now returns the current time.
	Now func() time.Time
	// Logger writes structured controller diagnostics.
	Logger *slog.Logger
	// Metrics optionally exports scheduler observations.
	Metrics *metrics.Metrics
}

// Engine coordinates the controller's scheduling and operator entry points.
type Engine struct {
	client    docker.Client
	store     *storage.Store
	validator validator.Validator
	options   Options
	// Serialize observations against local mutations, including writes outside SQLite.
	mu                sync.Mutex
	ready             atomic.Bool
	unknown           atomic.Uint64
	clusterID         string
	lastReconcile     atomic.Pointer[time.Time]
	discoveryOK       bool
	observationFailed bool
}

// New assembles the execution engine. The caller owns the database process lock.
func New(store *storage.Store, client docker.Client, options Options) *Engine {
	return &Engine{store: store, client: client, validator: validator.New(options.Timezone), options: options}
}

// Start binds the database, discovers jobs, and recovers saved state before accepting writes.
func (e *Engine) Start(ctx context.Context) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.Ready() {
		return nil
	}
	clusterID, clusterErr := e.client.SwarmClusterID(ctx)
	if clusterErr != nil {
		return fmt.Errorf("read Swarm cluster ID: %w", clusterErr)
	}
	if err := e.store.BindCluster(ctx, clusterID, e.now()); err != nil {
		return fmt.Errorf("bind controller database: %w", err)
	}
	e.clusterID = clusterID
	if err := e.discover(ctx); err != nil {
		return fmt.Errorf("discover jobs at startup: %w", err)
	}
	e.discoveryOK = true
	e.observationFailed = false
	if err := e.reconcile(ctx); err != nil {
		return fmt.Errorf("recover runs at startup: %w", err)
	}
	if err := e.processDue(ctx, false); err != nil {
		return fmt.Errorf("recover schedules at startup: %w", err)
	}
	e.reconciled(ctx)
	e.ready.Store(true)
	e.options.Logger.InfoContext(ctx, "controller ready")
	return nil
}

// Ready reports whether the startup barrier has opened.
func (e *Engine) Ready() bool { return e.ready.Load() }

// UnknownCount returns the number of transitions into an uncertain state in this process.
func (e *Engine) UnknownCount() uint64 { return e.unknown.Load() }

// Discover refreshes jobs from a complete Swarm inventory.
func (e *Engine) Discover(ctx context.Context) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	if !e.Ready() {
		return domain.ErrNotReady
	}
	err := e.discover(ctx)
	e.discoveryOK = err == nil
	if err == nil {
		e.refreshJobMetrics(ctx)
	}
	return err
}

// Poll reconciles outstanding runs and processes due schedule occurrences.
func (e *Engine) Poll(ctx context.Context) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	if !e.Ready() {
		return domain.ErrNotReady
	}
	e.observationFailed = false
	if err := e.reconcile(ctx); err != nil {
		return err
	}
	if err := e.processDue(ctx, true); err != nil {
		return err
	}
	e.reconciled(ctx)
	return nil
}

// Serve runs background discovery, schedule processing, and retention until cancellation.
func (e *Engine) Serve(ctx context.Context) error {
	if !e.Ready() {
		return domain.ErrNotReady
	}
	defer e.ready.Store(false)
	discovery := time.NewTicker(e.options.DiscoveryInterval)
	polling := time.NewTicker(e.options.PollInterval)
	defer discovery.Stop()
	defer polling.Stop()
	e.pollAndLog(ctx)
	var lastRetentionDay time.Time
	if e.cleanupAndLog(ctx) {
		lastRetentionDay = e.now().Truncate(retentionInterval)
	}
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-discovery.C:
			if err := e.Discover(ctx); err != nil {
				e.options.Logger.ErrorContext(ctx, "service discovery failed")
			}
			day := e.now().Truncate(retentionInterval)
			if day.After(lastRetentionDay) {
				if e.cleanupAndLog(ctx) {
					lastRetentionDay = day
				}
			}
		case <-polling.C:
			e.pollAndLog(ctx)
		}
	}
}

func (e *Engine) pollAndLog(ctx context.Context) {
	if err := e.Poll(ctx); err != nil && ctx.Err() == nil {
		e.options.Logger.ErrorContext(ctx, "run reconciliation or scheduling failed")
	}
}

func (e *Engine) cleanupAndLog(ctx context.Context) bool {
	e.mu.Lock()
	defer e.mu.Unlock()
	if err := e.store.RetentionCleanup(ctx, e.cutoff(e.now())); err != nil {
		e.options.Logger.ErrorContext(ctx, "retention cleanup failed")
		return false
	}
	return true
}

func (e *Engine) now() time.Time { return e.options.Now().UTC() }

func (e *Engine) cutoff(now time.Time) time.Time { return now.AddDate(0, 0, -e.options.RetentionDays) }

func (e *Engine) updateState(run *domain.Run, stage domain.Stage, status domain.Status, reason domain.Code) {
	run.Stage, run.Status, run.Reason = stage, status, optional(reason)
	run.UpdatedAt = domain.At(e.now())
}

func (e *Engine) finish(run *domain.Run, stage domain.Stage, status domain.Status, reason domain.Code) {
	e.updateState(run, stage, status, reason)
	run.FinishedAt = &run.UpdatedAt
	run.HoldsSlot = false
}

func noCollection(run *domain.Run, reason domain.Code) {
	run.CollectionStatus = domain.CollectionNotStarted
	value := string(reason)
	run.CollectionReason = &value
}

func newRun(job domain.Job, serviceID string, source domain.Source, now time.Time) domain.Run {
	at := domain.At(now)
	return domain.Run{
		ID: uuid.NewString(), JobID: job.ID, ServiceID: serviceID, TriggerSource: source,
		ScheduleExpr: job.ScheduleExpr, EffectiveTZ: job.EffectiveTZ, Stage: domain.Preparing,
		Status: domain.Pending, HoldsSlot: true, CollectionStatus: domain.CollectionPending,
		CreatedAt: at, UpdatedAt: at,
	}
}

func newAudit(jobID, runID, eventType string, source domain.Source, now time.Time) domain.AuditEvent {
	return domain.AuditEvent{
		ID: uuid.NewString(), JobID: optional(jobID), RunID: optional(runID),
		Type: eventType, Source: source, CreatedAt: domain.At(now),
	}
}

func optional[T ~string](value T) *T {
	if value == "" {
		return nil
	}
	return &value
}

func value[T any](pointer *T) T {
	if pointer == nil {
		var zero T
		return zero
	}
	return *pointer
}

func atOrNil(t time.Time) *domain.Timestamp {
	if t.IsZero() {
		return nil
	}
	at := domain.At(t)
	return &at
}

func sameService(first, last swarm.Service, id string) bool {
	return first.ID == id && last.ID == id && first.Version == last.Version
}

func operation(kind error, code domain.Code) *domain.OperationError {
	return &domain.OperationError{Kind: kind, Code: code}
}

func occupied(holder domain.Run) *domain.OperationError {
	code := domain.PreviousActive
	if holder.Status == domain.Unknown {
		code = domain.PreviousUncertain
	}
	return &domain.OperationError{Kind: domain.ErrConflict, Code: code, BlockingRunID: holder.ID}
}

func isMissing(err error) bool { return errors.Is(err, storage.ErrNotFound) }
