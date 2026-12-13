package engine

import (
	"context"

	"github.com/swarm-deploy/cron-controller/internal/domain"
)

// ResolutionPreview reports the current safe decision for releasing a run's slot.
type ResolutionPreview struct {
	// CanResolve is true when live evidence establishes that the slot can be released.
	CanResolve bool
	// BlockReason describes why the slot cannot be released.
	BlockReason domain.Code
	// ServiceID is the service incarnation examined for resolution.
	ServiceID string
	// ServiceVersion is the observed version, when the service exists.
	ServiceVersion *uint64
	// ServiceRemoved indicates confirmed removal of the targeted service.
	ServiceRemoved bool
}

// PreviewResolution observes a held uncertain run without changing state.
func (e *Engine) PreviewResolution(ctx context.Context, run domain.Run, tasks []domain.RunTask) ResolutionPreview {
	result := ResolutionPreview{ServiceID: run.ServiceID, BlockReason: domain.UnsafeResolution}
	if !e.Ready() || !run.HoldsSlot || run.Status != domain.Unknown || run.ServiceVersionBefore == nil {
		return result
	}
	observed, safe, err := e.checkManualResolution(ctx, run, tasks)
	if err != nil {
		return result
	}
	result.ServiceRemoved = observed.deleted
	if !observed.deleted && observed.service.ID != "" {
		result.ServiceVersion = &observed.service.Version.Index
	}
	if safe {
		result.CanResolve, result.BlockReason = true, ""
	}
	return result
}
