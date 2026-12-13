package collector

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net"
	"sync"
	"time"

	"github.com/containerd/errdefs"
	"github.com/docker/docker/api/types/container"

	"github.com/swarm-deploy/cron-controller/internal/artifacts"
	"github.com/swarm-deploy/cron-controller/internal/docker"
	"github.com/swarm-deploy/cron-controller/internal/domain"
	"github.com/swarm-deploy/cron-controller/internal/registry"
	"github.com/swarm-deploy/cron-controller/internal/storage"
)

const (
	workers        = 4
	maxAttempts    = 3
	attemptTimeout = 20 * time.Second
	cycleTimeout   = 75 * time.Second
	pollInterval   = 500 * time.Millisecond
	writeTimeout   = 5 * time.Second
)

// Collector consumes the persistent task collection queue.
type Collector struct {
	store    *storage.Store
	docker   docker.Client
	registry *registry.Client
	logger   *slog.Logger
	now      func() time.Time
}

// New assembles the background artifact collector.
func New(
	store *storage.Store, client docker.Client, registries *registry.Client, logger *slog.Logger, now func() time.Time,
) *Collector {
	return &Collector{store: store, docker: client, registry: registries, logger: logger, now: now}
}

// Serve starts four workers and waits for them to exit on cancellation.
func (c *Collector) Serve(ctx context.Context) error {
	var group sync.WaitGroup
	for range workers {
		group.Go(func() { c.work(ctx) })
	}
	group.Wait()
	return nil
}

func (c *Collector) work(ctx context.Context) {
	ticker := time.NewTicker(pollInterval)
	defer ticker.Stop()
	for ctx.Err() == nil {
		task, err := c.store.ClaimCollection(ctx, c.now(), attemptTimeout+writeTimeout, cycleTimeout, maxAttempts)
		switch {
		case err == nil:
			c.attempt(ctx, task)
			continue
		case !errors.Is(err, storage.ErrNotFound) && ctx.Err() == nil:
			c.logger.ErrorContext(ctx, "claim artifact collection failed",
				"operation", "claim_collection", "error", artifacts.SafeError(err))
		}
		select {
		case <-ctx.Done():
		case <-ticker.C:
		}
	}
}

type outcome struct {
	status domain.CollectionStatus
	reason string
	retry  bool
}

func (c *Collector) attempt(ctx context.Context, task domain.RunTask) {
	deadline := minTime(c.now().Add(attemptTimeout), task.CollectionDeadline.Time)
	// Use a duration so an injected clock can test queue timing independently of wall time.
	attempt, cancel := context.WithTimeout(ctx, deadline.Sub(c.now()))
	defer cancel()
	task.NextAttemptAt = nil
	result := c.collect(attempt, &task)
	if ctx.Err() != nil {
		// The persisted lease and attempt remain available for recovery after shutdown.
		return
	}
	result = retry(task, result, c.now())
	if result.retry {
		at := domain.At(c.now().Add(retryDelay(task.CollectionAttempts)))
		task.NextAttemptAt = &at
	}
	task.CollectionStatus, task.CollectionReason = result.status, nil
	if result.reason != "" {
		task.CollectionReason = &result.reason
	}
	write, stop := context.WithTimeout(context.WithoutCancel(ctx), writeTimeout)
	defer stop()
	if err := c.store.FinishCollection(write, task); err != nil {
		c.logger.ErrorContext(ctx, "persist artifact collection outcome failed",
			"operation", "finish_collection", "run_id", task.RunID, "task_id", task.ID,
			"error", artifacts.SafeError(err))
	}
}

func minTime(a, b time.Time) time.Time {
	if a.Before(b) {
		return a
	}
	return b
}

func retryDelay(attempts int) time.Duration {
	const first, second = 2 * time.Second, 8 * time.Second
	if attempts == 1 {
		return first
	}
	return second
}

func retry(task domain.RunTask, result outcome, now time.Time) outcome {
	if result.retry && task.CollectionAttempts < maxAttempts &&
		now.Add(retryDelay(task.CollectionAttempts)).Before(task.CollectionDeadline.Time) {
		result.status = domain.CollectionPending
		return result
	}
	result.retry = false
	return result
}

func (c *Collector) collect(ctx context.Context, task *domain.RunTask) outcome {
	rules, result := c.rules(ctx, task)
	if result.status != domain.CollectionPending {
		return result
	}
	tty, err := c.taskTTY(ctx, *task)
	if err != nil {
		return dockerFailure(err)
	}
	task.TTY = &tty
	reader, err := c.docker.TaskLogs(ctx, task.ID, logOptions("all"))
	if err != nil {
		return dockerFailure(err)
	}
	defer func() { _ = reader.Close() }()
	p := newProjector(c.store, *task, rules)
	long, readErr := readStream(reader, tty, rawLimit, lineLimit, func(line streamLine) error {
		return p.project(ctx, line)
	})
	return p.finish(ctx, readErr, long)
}

func (c *Collector) taskTTY(ctx context.Context, task domain.RunTask) (bool, error) {
	if task.TTY != nil {
		return *task.TTY, nil
	}
	return c.docker.TaskTTY(ctx, task.ID)
}

func logOptions(tail string) container.LogsOptions {
	return container.LogsOptions{ShowStdout: true, ShowStderr: true, Timestamps: true, Tail: tail}
}

func (c *Collector) rules(ctx context.Context, task *domain.RunTask) (artifacts.Rules, outcome) {
	if task.RulesJSON != nil {
		var rules artifacts.Rules
		if json.Unmarshal([]byte(*task.RulesJSON), &rules) != nil || len(rules.Mapping) == 0 {
			return artifacts.Rules{}, outcome{status: domain.CollectionInvalid, reason: artifacts.InvalidReason}
		}
		return rules, outcome{status: domain.CollectionPending}
	}
	if task.RulesSource == artifacts.Service {
		return artifacts.Rules{}, outcome{status: domain.CollectionInvalid, reason: artifacts.InvalidReason}
	}
	labels, err := c.registry.Labels(ctx, *task)
	if err != nil {
		return artifacts.Rules{}, outcome{status: domain.CollectionUnavailable, reason: err.Error()}
	}
	source, rules, state := artifacts.Select(nil, labels, true)
	task.RulesSource = source
	reason := ""
	switch state { //nolint:exhaustive // Select returns only these rule-resolution states.
	case domain.CollectionPending:
		snapshot := rules.Snapshot()
		task.RulesJSON = &snapshot
	case domain.CollectionInvalid:
		reason = artifacts.InvalidReason
	}
	return rules, outcome{status: state, reason: reason}
}

func dockerFailure(err error) outcome {
	switch {
	case errdefs.IsNotFound(err):
		return outcome{status: domain.CollectionUnavailable, reason: "task_logs_missing"}
	case errdefs.IsUnavailable(err), errdefs.IsInternal(err), errdefs.IsDeadlineExceeded(err),
		errors.Is(err, context.DeadlineExceeded), errors.Is(err, context.Canceled):
		return outcome{status: domain.CollectionUnavailable, reason: "docker_logs_transient", retry: true}
	default:
		var network net.Error
		return outcome{
			status: domain.CollectionUnavailable, reason: "docker_logs_unavailable", retry: errors.As(err, &network),
		}
	}
}
