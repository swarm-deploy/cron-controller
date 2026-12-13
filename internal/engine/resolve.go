package engine

import (
	"context"
	"strings"

	"github.com/docker/docker/api/types/swarm"

	"github.com/swarm-deploy/cron-controller/internal/domain"
)

// ResolveRunRequest records an operator's decision about an uncertain run.
type ResolveRunRequest struct {
	// RunID is the uncertain run to release.
	RunID string `json:"run_id"`
	// ServiceID is the service incarnation shown in the resolution preview.
	ServiceID string `json:"service_id,omitempty"`
	// ServiceVersion is the version shown in the resolution preview.
	ServiceVersion *uint64 `json:"service_version,omitempty"`
	// ServiceRemoved is the observed service removal from the resolution preview.
	ServiceRemoved bool `json:"service_removed,omitempty"`
	// Actor identifies the operator making the decision.
	Actor string `json:"actor"`
	// Reason is the operator's justification.
	Reason string `json:"reason"`
	// IdempotencyKey identifies this resolution across retries.
	IdempotencyKey string `json:"idempotency_key"`
}

type resolutionReceipt struct {
	// Run stores the result returned by an idempotent slot release.
	Run domain.Run `json:"run"`
	// Version is the service version observed at release.
	Version *uint64 `json:"service_version"`
	// Deleted indicates that the target service was confirmed absent.
	Deleted bool `json:"service_deleted"`
}

// ResolveRun releases a proven quiet uncertain slot and records the operator decision.
func (e *Engine) ResolveRun(ctx context.Context, req ResolveRunRequest) (domain.Run, error) {
	if !e.Ready() {
		return domain.Run{}, domain.ErrNotReady
	}
	digest, err := requestDigest(req.IdempotencyKey, req)
	if err != nil {
		return domain.Run{}, err
	}
	replay, found, err := e.replay(ctx, req.IdempotencyKey, digest, resolveAccepted, resolveRejected)
	if found || err != nil {
		return replay, err
	}
	run, lookupErr := e.store.Run(ctx, req.RunID)
	lockKey := "__missing:" + req.IdempotencyKey
	if lookupErr == nil {
		lockKey = run.JobID
	} else if !isMissing(lookupErr) {
		return domain.Run{}, lookupErr
	}
	unlock := e.jobLocks.lock(lockKey)
	defer unlock()
	replay, found, err = e.replay(ctx, req.IdempotencyKey, digest, resolveAccepted, resolveRejected)
	if found || err != nil {
		return replay, err
	}
	return e.resolve(ctx, req, digest)
}

func (e *Engine) resolve(ctx context.Context, req ResolveRunRequest, digest string) (domain.Run, error) {
	run, err := e.store.Run(ctx, req.RunID)
	switch {
	case isMissing(err):
		return e.rejectResolution(ctx, req, digest, domain.Run{}, operation(domain.ErrNotFound, domain.InvalidRequest))
	case err != nil:
		return domain.Run{}, err
	}
	if code := validateResolution(req, run); code != nil {
		return e.rejectResolution(ctx, req, digest, run, code)
	}
	saved, err := e.store.RunTasks(ctx, run.ID)
	if err != nil {
		return domain.Run{}, err
	}
	observed, safe, err := e.checkManualResolution(ctx, run, saved)
	if err != nil {
		return domain.Run{}, err
	}
	if !safe {
		return e.rejectResolution(ctx, req, digest, run, operation(domain.ErrConflict, domain.UnsafeResolution))
	}
	if req.ServiceID != "" && !resolutionMatches(req, run, observed) {
		return e.rejectResolution(ctx, req, digest, run, operation(domain.ErrConflict, domain.StalePreview))
	}
	result, err := e.releaseResolved(ctx, req, digest, run, observed)
	if err == nil {
		e.refreshJobMetrics(ctx)
	}
	return result, err
}

func resolutionMatches(req ResolveRunRequest, run domain.Run, observed observation) bool {
	return req.ServiceID == run.ServiceID && req.ServiceRemoved == observed.deleted &&
		(observed.deleted || (req.ServiceVersion != nil && *req.ServiceVersion == observed.service.Version.Index))
}

func validateResolution(req ResolveRunRequest, run domain.Run) *domain.OperationError {
	switch {
	case strings.TrimSpace(req.Reason) == "":
		return operation(domain.ErrUnprocessable, domain.InvalidRequest)
	case run.Status != domain.Unknown || !run.HoldsSlot || run.ServiceVersionBefore == nil:
		return operation(domain.ErrConflict, domain.UnsafeResolution)
	default:
		return nil
	}
}

func safeResolution(run domain.Run, observed observation, saved []domain.RunTask) bool {
	if !observed.allTerminal(run.ServiceID, saved) {
		return false
	}
	if observed.deleted {
		return true
	}
	_, idle := observed.idle()
	return idle && observed.service.Version.Index > value(run.ServiceVersionBefore)
}

func (e *Engine) checkManualResolution(
	ctx context.Context, run domain.Run, saved []domain.RunTask,
) (observation, bool, error) {
	job, err := e.store.Job(ctx, run.JobID)
	if err != nil {
		return observation{}, false, err
	}
	observed, ok := e.observeForResolution(ctx, run.ServiceID, saved)
	if !ok || !safeManualResolution(run, observed, saved) {
		return observed, false, nil
	}
	if job.CurrentServiceID != nil && *job.CurrentServiceID != run.ServiceID {
		current, currentOK := e.observeForResolution(ctx, *job.CurrentServiceID, nil)
		if !currentOK || !safeCurrentBinding(current, *job.CurrentServiceID) {
			return observed, false, nil
		}
	}
	return observed, true, nil
}

func (e *Engine) observeForResolution(
	ctx context.Context, serviceID string, saved []domain.RunTask,
) (observation, bool) {
	observed, err := e.observe(ctx, serviceID, true, saved)
	return observed, err == nil
}

func safeManualResolution(run domain.Run, observed observation, saved []domain.RunTask) bool {
	seen, ok := observed.allLiveTerminal(run.ServiceID)
	if !ok {
		return false
	}
	for _, task := range saved {
		if _, present := seen[task.ID]; present || observed.savedTerminal(task) {
			continue
		}
		if task.NodeID != "" && observed.nodes[task.NodeID].Status.State != swarm.NodeStateReady {
			return false
		}
	}
	if observed.deleted {
		return true
	}
	_, idle := observed.idle()
	return idle && observed.service.Version.Index > value(run.ServiceVersionBefore)
}

func safeCurrentBinding(observed observation, serviceID string) bool {
	if _, ok := observed.allLiveTerminal(serviceID); !ok {
		return false
	}
	if observed.deleted {
		return true
	}
	_, idle := observed.idle()
	return idle
}

func (e *Engine) rejectResolution(
	ctx context.Context, req ResolveRunRequest, digest string, run domain.Run, rejection *domain.OperationError,
) (domain.Run, error) {
	event := newAudit(run.JobID, run.ID, resolveRejected, domain.Manual, e.now())
	if err := e.reject(ctx, event, req.Actor, req.IdempotencyKey, digest, rejection); err != nil {
		return domain.Run{}, err
	}
	return domain.Run{}, rejection
}

func (e *Engine) releaseResolved(
	ctx context.Context, req ResolveRunRequest, digest string, run domain.Run, observed observation,
) (domain.Run, error) {
	e.finish(&run, domain.Finished, domain.Unknown, domain.Resolved)
	event := newAudit(run.JobID, run.ID, resolveAccepted, domain.Manual, e.now())
	event.Actor, event.IdempotencyKey, event.RequestFingerprint = optional(req.Actor), &req.IdempotencyKey, &digest
	event.ResultID, event.Reason = &run.ID, &req.Reason
	err := e.store.WithinTransaction(ctx, func(ctx context.Context) error {
		if err := e.store.SaveRun(ctx, run); err != nil {
			return err
		}
		if err := e.store.CloseUnobservedCollection(ctx, run); err != nil {
			return err
		}
		current, err := e.store.Run(ctx, run.ID)
		if err != nil {
			return err
		}
		run = current
		receipt := resolutionReceipt{Run: run, Deleted: observed.deleted}
		if !observed.deleted {
			receipt.Version = &observed.service.Version.Index
		}
		return e.accept(ctx, event, receipt)
	})
	return run, err
}
