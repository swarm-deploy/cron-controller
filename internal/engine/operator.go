package engine

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	"github.com/docker/docker/api/types/swarm"

	"github.com/swarm-deploy/cron-controller/internal/domain"
)

const (
	startAccepted   = "start_run_result"
	startRejected   = "start_run_rejected"
	resolveAccepted = "resolve_run_result"
	resolveRejected = "resolve_run_rejected"
)

// StartRunRequest identifies the exact service revision approved by an operator.
type StartRunRequest struct {
	// JobID is the stable scheduled job ID.
	JobID string `json:"job_id"`
	// ServiceID is the current Swarm service incarnation from the preview.
	ServiceID string `json:"service_id"`
	// ServiceVersion is the optimistic Docker version from the preview.
	ServiceVersion uint64 `json:"service_version"`
	// RerunOf optionally identifies a previous run of this service incarnation.
	RerunOf string `json:"rerun_of"`
	// Actor identifies the requester.
	Actor string `json:"actor"`
	// IdempotencyKey identifies this operator operation across retries.
	IdempotencyKey string `json:"idempotency_key"`
}

// StartServiceRunRequest identifies a manual launch by the current Swarm service ID.
type StartServiceRunRequest struct {
	// ServiceID is the exact current Swarm service incarnation.
	ServiceID string `json:"service_id"`
	// Actor identifies the requester.
	Actor string `json:"actor"`
	// IdempotencyKey identifies this operation across retries.
	IdempotencyKey string `json:"idempotency_key"`
}

// StartRun admits a manual run or rerun using the previewed service revision.
func (e *Engine) StartRun(ctx context.Context, req StartRunRequest) (domain.Run, error) {
	fingerprint, err := requestDigest(req.IdempotencyKey, req)
	if err != nil {
		return domain.Run{}, err
	}
	return e.startRun(ctx, req, &req.ServiceVersion, fingerprint)
}

// StartServiceRun admits a manual launch and pins the service revision observed by the controller.
func (e *Engine) StartServiceRun(ctx context.Context, req StartServiceRunRequest) (domain.Run, error) {
	fingerprint, err := requestDigest(req.IdempotencyKey, req)
	if err != nil {
		return domain.Run{}, err
	}
	return e.startRun(ctx, StartRunRequest{
		ServiceID: req.ServiceID, Actor: req.Actor, IdempotencyKey: req.IdempotencyKey,
	}, nil, fingerprint)
}

func (e *Engine) startRun(
	ctx context.Context, req StartRunRequest, expectedVersion *uint64, fingerprint string,
) (domain.Run, error) {
	if !e.Ready() {
		return domain.Run{}, domain.ErrNotReady
	}
	unlockKey := e.keyLocks.lock(req.IdempotencyKey)
	defer unlockKey()
	replay, found, err := e.replay(ctx, req.IdempotencyKey, fingerprint, startAccepted, startRejected)
	if found || err != nil {
		return replay, err
	}
	if expectedVersion == nil {
		jobID, lookupErr := e.store.JobIDByServiceID(ctx, req.ServiceID)
		if isMissing(lookupErr) {
			return domain.Run{}, operation(domain.ErrNotFound, domain.InvalidRequest)
		}
		if lookupErr != nil {
			return domain.Run{}, lookupErr
		}
		req.JobID = jobID
	}
	unlockJob := e.jobLocks.lock(req.JobID)
	defer unlockJob()
	job, version, rejection, err := e.admitStart(ctx, req, expectedVersion)
	if err != nil {
		return domain.Run{}, err
	}
	run, err := e.reserveStart(ctx, job, req, fingerprint, rejection)
	if err != nil {
		return domain.Run{}, err
	}
	result, err := e.dispatch(ctx, job, run, &version, nil)
	if err == nil {
		e.refreshJobMetrics(ctx)
	}
	return result, err
}

func (e *Engine) admitStart(
	ctx context.Context, req StartRunRequest, expectedVersion *uint64,
) (domain.Job, uint64, *domain.OperationError, error) {
	job, err := e.store.Job(ctx, req.JobID)
	if isMissing(err) {
		return domain.Job{}, 0, operation(domain.ErrNotFound, domain.InvalidRequest), nil
	}
	if err != nil {
		return domain.Job{}, 0, nil, err
	}
	if !job.ServiceExists || req.ServiceID == "" || req.ServiceID != value(job.CurrentServiceID) {
		return job, 0, operation(domain.ErrConflict, domain.StalePreview), nil
	}
	if req.RerunOf != "" {
		compatible, lookupErr := e.compatibleRerun(ctx, req.RerunOf, job)
		if lookupErr != nil {
			return job, 0, nil, lookupErr
		}
		if !compatible {
			return job, 0, operation(domain.ErrConflict, domain.InvalidRerun), nil
		}
	}
	service, err := e.client.InspectService(ctx, req.ServiceID)
	if err != nil {
		return job, 0, operation(domain.ErrConflict, domain.ServiceUnavailable), nil
	}
	version := service.Version.Index
	if service.ID != req.ServiceID || service.Spec.Name != job.ServiceName ||
		(expectedVersion != nil && version != *expectedVersion) {
		return job, 0, operation(domain.ErrConflict, domain.StalePreview), nil
	}
	if _, code := e.validator.Validate(service); code != "" {
		return job, 0, operation(domain.ErrUnprocessable, code), nil
	}
	return job, version, nil, nil
}

func (e *Engine) compatibleRerun(ctx context.Context, id string, job domain.Job) (bool, error) {
	source, err := e.store.Run(ctx, id)
	if isMissing(err) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return source.JobID == job.ID && source.ServiceID == value(job.CurrentServiceID), nil
}

func (e *Engine) reserveStart(
	ctx context.Context, job domain.Job, req StartRunRequest, digest string, rejection *domain.OperationError,
) (domain.Run, error) {
	source := domain.Manual
	if req.RerunOf != "" {
		source = domain.Rerun
	}
	run := newRun(job, req.ServiceID, source, e.now())
	run.RerunOf, run.Actor = optional(req.RerunOf), optional(req.Actor)
	run.IdempotencyKey, run.RequestFingerprint = &req.IdempotencyKey, &digest

	err := e.store.WithinTransaction(ctx, func(ctx context.Context) error {
		if rejection == nil {
			holder, err := e.store.Holder(ctx, job.ID)
			switch {
			case err == nil:
				rejection = occupied(holder)
			case !isMissing(err):
				return err
			}
		}
		if rejection != nil {
			event := newAudit(job.ID, "", startRejected, source, e.now())
			return e.reject(ctx, event, req.Actor, req.IdempotencyKey, digest, rejection)
		}
		return e.store.InsertRun(ctx, run)
	})
	if err != nil {
		return domain.Run{}, err
	}
	if rejection != nil {
		return domain.Run{}, rejection
	}
	return run, nil
}

func (e *Engine) saveStartReceipt(ctx context.Context, run domain.Run) error {
	if run.IdempotencyKey == nil {
		return nil
	}
	existing, err := e.store.AuditByKey(ctx, *run.IdempotencyKey)
	if err == nil {
		if existing.Type == startAccepted &&
			value(existing.RequestFingerprint) == value(run.RequestFingerprint) &&
			value(existing.ResultID) == run.ID {
			return nil
		}
		return operation(domain.ErrConflict, domain.IdempotencyConflict)
	}
	if !isMissing(err) {
		return err
	}
	event := newAudit(run.JobID, run.ID, startAccepted, run.TriggerSource, e.now())
	event.IdempotencyKey, event.RequestFingerprint = run.IdempotencyKey, run.RequestFingerprint
	event.Actor, event.ResultID = run.Actor, &run.ID
	return e.accept(ctx, event, run)
}

func (e *Engine) accept(ctx context.Context, event domain.AuditEvent, result any) error {
	payload, err := encodeJSON(result)
	if err != nil {
		return err
	}
	event.PayloadJSON = &payload
	return e.store.InsertAudit(ctx, event)
}

func (e *Engine) reject(
	ctx context.Context, event domain.AuditEvent, actor, key, digest string, rejection *domain.OperationError,
) error {
	event.Actor, event.IdempotencyKey, event.RequestFingerprint = optional(actor), &key, &digest
	reason := string(rejection.Code)
	event.Reason, event.ResultID = &reason, optional(rejection.BlockingRunID)
	kind := rejection.Kind.Error()
	event.PayloadJSON = &kind
	return e.store.InsertAudit(ctx, event)
}

func requestDigest(key string, req any) (string, error) {
	if strings.TrimSpace(key) == "" {
		return "", operation(domain.ErrUnprocessable, domain.InvalidRequest)
	}
	return digestJSON(req)
}

func (e *Engine) replay(
	ctx context.Context, key, digest, accepted, rejected string,
) (domain.Run, bool, error) {
	event, err := e.store.AuditByKey(ctx, key)
	if err == nil {
		run, replayErr := replayAudit(event, digest, accepted, rejected)
		return run, true, replayErr
	}
	if !isMissing(err) {
		return domain.Run{}, false, err
	}
	run, err := e.store.RunByKey(ctx, key)
	if isMissing(err) {
		return domain.Run{}, false, nil
	}
	if err != nil {
		return domain.Run{}, false, err
	}
	if accepted != startAccepted || value(run.RequestFingerprint) != digest {
		return domain.Run{}, true, operation(domain.ErrConflict, domain.IdempotencyConflict)
	}
	return run, true, nil
}

func replayAudit(event domain.AuditEvent, digest, accepted, rejected string) (domain.Run, error) {
	if value(event.RequestFingerprint) != digest || (event.Type != accepted && event.Type != rejected) {
		return domain.Run{}, operation(domain.ErrConflict, domain.IdempotencyConflict)
	}
	if event.Type == rejected {
		kind := replayErrorKind(value(event.PayloadJSON))
		return domain.Run{}, &domain.OperationError{
			Kind: kind, Code: domain.Code(value(event.Reason)), BlockingRunID: value(event.ResultID),
		}
	}
	if event.Type == resolveAccepted {
		var receipt resolutionReceipt
		err := decodeJSON(value(event.PayloadJSON), &receipt)
		return receipt.Run, err
	}
	var run domain.Run
	if err := decodeJSON(value(event.PayloadJSON), &run); err != nil {
		return domain.Run{}, err
	}
	return run, nil
}

func replayErrorKind(kind string) error {
	switch kind {
	case domain.ErrUnprocessable.Error():
		return domain.ErrUnprocessable
	case domain.ErrNotFound.Error():
		return domain.ErrNotFound
	default:
		return domain.ErrConflict
	}
}

func decodeJSON(payload string, dest any) error {
	if err := json.Unmarshal([]byte(payload), dest); err != nil {
		return fmt.Errorf("decode persisted controller data: %w", err)
	}
	return nil
}

func previewObservationError(err error) domain.Code {
	if errors.Is(err, errUnstableService) {
		return domain.StalePreview
	}
	return domain.ServiceUnavailable
}

func matchesJob(service swarm.Service, job domain.Job) bool {
	return service.ID == value(job.CurrentServiceID) && service.Spec.Name == job.ServiceName
}
