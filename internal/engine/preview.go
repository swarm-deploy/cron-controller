package engine

import (
	"bytes"
	"context"
	"encoding/json"

	"github.com/swarm-deploy/cron-controller/internal/domain"
	"github.com/swarm-deploy/cron-controller/internal/validator"
)

// VisibleChange describes the old and new values of an allowlisted field.
type VisibleChange struct {
	// Original is the field value captured with the source run.
	Original json.RawMessage `json:"original"`
	// Current is the field value in the fresh service snapshot.
	Current json.RawMessage `json:"current"`
}

// LaunchPreview exposes the safe spec fields and current admission decision.
type LaunchPreview struct {
	// JobID is the job to start.
	JobID string `json:"job_id"`
	// RerunOf optionally identifies the source run.
	RerunOf string `json:"rerun_of,omitempty"`
	// Original is the source run's allowlisted spec if one was captured.
	Original *validator.SpecSummary `json:"original"`
	// Current is the freshly confirmed, allowlisted service spec.
	Current *validator.SpecSummary `json:"current"`
	// ComparisonScope identifies which spec fields are compared.
	ComparisonScope string `json:"comparison_scope"`
	// Diff contains the changed allowlisted fields.
	Diff map[string]VisibleChange `json:"diff"`
	// NextDueAt is the saved scheduled occurrence.
	NextDueAt *domain.Timestamp `json:"next_due_at"`
	// CanStart reports whether the current snapshot passed launch checks.
	CanStart bool `json:"can_start"`
	// BlockReason explains the admission decision when the launch is blocked.
	BlockReason domain.Code `json:"block_reason,omitempty"`
	// BlockingRunID identifies the slot holder if one blocked the launch.
	BlockingRunID string `json:"blocking_run_id,omitempty"`
}

// GetLaunchPreview observes the live service and compares the visible fields of an optional source run.
func (e *Engine) GetLaunchPreview(ctx context.Context, jobID, rerunOf string) (LaunchPreview, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if !e.Ready() {
		return LaunchPreview{}, domain.ErrNotReady
	}
	job, lookupErr := e.store.Job(ctx, jobID)
	switch {
	case isMissing(lookupErr):
		return LaunchPreview{}, operation(domain.ErrNotFound, domain.InvalidRequest)
	case lookupErr != nil:
		return LaunchPreview{}, lookupErr
	}
	preview := LaunchPreview{
		JobID: jobID, RerunOf: rerunOf, NextDueAt: job.NextDueAt,
		ComparisonScope: "visible_fields_only", Diff: map[string]VisibleChange{},
	}
	if rerunOf != "" {
		if err := e.loadOriginal(ctx, &preview, job); err != nil {
			return LaunchPreview{}, err
		}
	}
	if err := e.previewCurrent(ctx, &preview, job); err != nil {
		return LaunchPreview{}, err
	}
	return preview, nil
}

func (e *Engine) loadOriginal(ctx context.Context, preview *LaunchPreview, job domain.Job) error {
	run, err := e.store.Run(ctx, preview.RerunOf)
	switch {
	case isMissing(err) || (err == nil && run.JobID != job.ID):
		return operation(domain.ErrConflict, domain.InvalidRerun)
	case err != nil:
		return err
	}
	if run.ServiceID != value(job.CurrentServiceID) {
		preview.BlockReason = domain.InvalidRerun
	}
	if run.SpecSummaryJSON != nil {
		preview.Original = new(validator.SpecSummary)
		return decodeJSON(*run.SpecSummaryJSON, preview.Original)
	}
	return nil
}

func (e *Engine) previewCurrent(ctx context.Context, preview *LaunchPreview, job domain.Job) error {
	if !job.ServiceExists || job.CurrentServiceID == nil {
		preview.block(domain.ServiceRemoved)
		return nil
	}
	observed, observeErr := e.observe(ctx, *job.CurrentServiceID, false, nil)
	if observeErr != nil {
		preview.block(previewObservationError(observeErr))
		return nil
	}
	parsed, code := e.validator.Validate(observed.service)
	expression := ""
	if code != domain.InvalidSchedule {
		expression = serviceExpression(observed.service)
	}
	current := validator.Summary(observed.service, expression, parsed.Timezone())
	preview.Current = &current
	if err := preview.compare(); err != nil {
		return err
	}
	return e.previewAdmission(ctx, preview, job, observed, code)
}

func (e *Engine) previewAdmission(
	ctx context.Context, preview *LaunchPreview, job domain.Job, observed observation, code domain.Code,
) error {
	if !matchesJob(observed.service, job) {
		preview.block(domain.StalePreview)
	}
	preview.block(code)
	holder, err := e.store.Holder(ctx, job.ID)
	switch {
	case err == nil:
		if preview.BlockReason == "" {
			preview.BlockReason, preview.BlockingRunID = occupied(holder).Code, holder.ID
		}
	case !isMissing(err):
		return err
	}
	if _, idle := observed.idle(); !idle {
		preview.block(domain.UnsafeIdle)
	}
	preview.CanStart = preview.BlockReason == ""
	return nil
}

func (p *LaunchPreview) block(reason domain.Code) {
	if p.BlockReason == "" {
		p.BlockReason = reason
	}
}

func (p *LaunchPreview) compare() error {
	if p.Original == nil {
		return nil
	}
	original, err := summaryFields(p.Original)
	if err != nil {
		return err
	}
	current, err := summaryFields(p.Current)
	if err != nil {
		return err
	}
	for name, latest := range current {
		if !bytes.Equal(original[name], latest) {
			p.Diff[name] = VisibleChange{Original: original[name], Current: latest}
		}
	}
	return nil
}

func summaryFields(summary *validator.SpecSummary) (map[string]json.RawMessage, error) {
	body, err := encodeJSON(summary)
	if err != nil {
		return nil, err
	}
	var fields map[string]json.RawMessage
	err = decodeJSON(body, &fields)
	return fields, err
}
