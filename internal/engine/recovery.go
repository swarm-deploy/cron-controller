package engine

import (
	"context"
	"slices"
	"sync/atomic"
	"time"

	"github.com/docker/docker/api/types/swarm"

	"github.com/swarm-deploy/cron-controller/internal/artifacts"
	"github.com/swarm-deploy/cron-controller/internal/domain"
)

const clockSkewTolerance = 500 * time.Millisecond

func (e *Engine) reconcile(ctx context.Context, obsFailed *atomic.Bool) error {
	runs, listErr := e.store.HeldRuns(ctx)
	if listErr != nil {
		return listErr
	}
	return e.runPollItems(ctx, groupPollWork(runs, nil), false, obsFailed)
}

func (e *Engine) reconcileRun(ctx context.Context, run domain.Run, obsFailed *atomic.Bool) error {
	if run.Stage == domain.Preparing {
		e.finish(&run, domain.Prepare, domain.Failed, domain.InterruptedBeforeWrite)
		noCollection(&run, domain.InterruptedBeforeWrite)
		_, err := e.persistLaunchResult(ctx, run)
		return err
	}
	previous := run.Status
	saved, err := e.store.RunTasks(ctx, run.ID)
	if err != nil {
		return err
	}
	observed, err := e.observe(ctx, run.ServiceID, false, saved)
	if err != nil {
		obsFailed.Store(true)
		e.options.Logger.ErrorContext(ctx, "run observation failed",
			"operation", "reconcile_run", "job_id", run.JobID, "run_id", run.ID,
			"service_id", run.ServiceID, "error", artifacts.SafeError(err))
		e.markUncertain(&run)
		return e.persistObservation(ctx, run, previous, nil)
	}
	intent, window, err := e.loadIntent(ctx, run.ID)
	if err != nil {
		return err
	}
	confirmed, competing, err := e.matchTasks(ctx, run, intent, window, observed)
	if err != nil {
		return err
	}
	if observed.failedNodeRead(saved) {
		obsFailed.Store(true)
	}
	e.applyObservation(&run, observed, saved, confirmed, competing)
	tasks := buildRunTasks(run.ID, observed, saved, confirmed, intent)
	return e.persistObservation(ctx, run, previous, tasks)
}

func (e *Engine) loadIntent(ctx context.Context, runID string) (dispatchIntent, time.Time, error) {
	event, err := e.store.RunAudit(ctx, runID, dispatchEvent)
	if isMissing(err) {
		return dispatchIntent{}, time.Time{}, nil
	}
	if err != nil {
		return dispatchIntent{}, time.Time{}, err
	}
	var intent dispatchIntent
	err = decodeJSON(value(event.PayloadJSON), &intent)
	return intent, event.CreatedAt.Time, err
}

func (e *Engine) matchTasks(
	ctx context.Context, run domain.Run, intent dispatchIntent, window time.Time, observed observation,
) ([]swarm.Task, bool, error) {
	var confirmed []swarm.Task
	competing := false
	seen := make(map[string]struct{}, len(observed.tasks))
	for _, task := range observed.tasks {
		if _, duplicate := seen[task.ID]; duplicate || task.ServiceID != run.ServiceID {
			competing = true
			continue
		}
		seen[task.ID] = struct{}{}
		match, err := matchesDispatch(run, intent, window, task)
		if err != nil {
			return nil, false, err
		}
		if match {
			owner, ownerErr := e.store.TaskOwner(ctx, task.ID)
			if ownerErr != nil && !isMissing(ownerErr) {
				return nil, false, ownerErr
			}
			if ownerErr == nil && owner != run.ID {
				competing = true
				continue
			}
			confirmed = append(confirmed, task)
			competing = competing || unsafeTask(observed, task)
			continue
		}
		competing = competing || nonMatchingCompetes(run, intent, window, observed, task)
	}
	return confirmed, competing, nil
}

func nonMatchingCompetes(
	run domain.Run, intent dispatchIntent, window time.Time, observed observation, task swarm.Task,
) bool {
	expectedGen := value(run.ExpectedForceUpdate)
	historical := observed.isConfirmedPreviousGeneration(task) &&
		(run.ExpectedForceUpdate == nil || task.Spec.ForceUpdate < expectedGen)
	nodeSafe := observed.reachable(task) || historical
	if !terminalEvidence(task) || !nodeSafe {
		return true
	}
	return intent.Template != "" && task.Spec.ForceUpdate == expectedGen &&
		inDispatchWindow(window, task.CreatedAt) && !slices.Contains(intent.PriorTasks, task.ID)
}

func inDispatchWindow(window, created time.Time) bool {
	return !created.IsZero() && !created.Before(window.Add(-clockSkewTolerance))
}

func matchesDispatch(
	run domain.Run, intent dispatchIntent, window time.Time, task swarm.Task,
) (bool, error) {
	if intent.Template == "" || run.ExpectedForceUpdate == nil || task.ID == "" ||
		task.Slot != slotOne || !inDispatchWindow(window, task.CreatedAt) ||
		task.Spec.ForceUpdate != *run.ExpectedForceUpdate || task.ID == value(run.PreviousTaskID) ||
		slices.Contains(intent.PriorTasks, task.ID) {
		return false, nil
	}
	got, err := fingerprint(run.ID, task.Spec)
	return got == intent.Template, err
}

func unsafeTask(observed observation, task swarm.Task) bool {
	switch task.Status.State {
	case swarm.TaskStateNew, swarm.TaskStateAllocated, swarm.TaskStatePending:
		return (task.NodeID != "" && !observed.reachable(task)) || task.DesiredState == swarm.TaskStateRemove
	case swarm.TaskStateAssigned, swarm.TaskStateAccepted, swarm.TaskStatePreparing,
		swarm.TaskStateReady, swarm.TaskStateStarting, swarm.TaskStateRunning:
		return !observed.reachable(task) || task.DesiredState == swarm.TaskStateRemove
	case swarm.TaskStateComplete, swarm.TaskStateFailed, swarm.TaskStateRejected, swarm.TaskStateShutdown:
		return !terminalEvidence(task) || !observed.reachable(task)
	case swarm.TaskStateRemove, swarm.TaskStateOrphaned:
		return true
	default:
		return true
	}
}

func (e *Engine) applyObservation(
	run *domain.Run, observed observation, saved []domain.RunTask, confirmed []swarm.Task, competing bool,
) {
	if run.ServiceVersionBefore == nil || observed.service.Version.Index <= *run.ServiceVersionBefore ||
		competing || unsettledObservation(observed.service.UpdateStatus, len(confirmed)) {
		e.markUncertain(run)
		return
	}
	if len(confirmed) == 0 {
		e.reconcileWithoutTask(run, observed, saved)
		return
	}
	latest, unique := latestTask(confirmed)
	if !unique || missingUnfinished(saved, observed) || contradictsHistory(saved, confirmed) {
		e.markUncertain(run)
		return
	}
	if run.StartedAt == nil {
		earliest := slices.MinFunc(confirmed, func(a, b swarm.Task) int {
			return a.CreatedAt.Compare(b.CreatedAt)
		})
		run.StartedAt = atOrNil(earliest.CreatedAt)
	}
	_, idle := observed.idle()
	if idle && observed.allTerminal(run.ServiceID, saved) {
		e.finishFromObservation(run, latest, saved)
		return
	}
	if terminalEvidence(latest) && observed.allTerminal(run.ServiceID, saved) {
		// The current service can still be about to create a replacement.
		e.markUncertain(run)
		return
	}
	e.markConfirmed(run, confirmed)
}

func (e *Engine) reconcileWithoutTask(run *domain.Run, observed observation, saved []domain.RunTask) {
	if safeResolution(*run, observed, saved) {
		e.finish(run, domain.Finished, domain.Unknown, domain.ResolvedAutomatically)
		return
	}
	if run.Stage == domain.Dispatching || len(saved) != 0 ||
		value(run.ExpectedForceUpdate) != observed.service.Spec.TaskTemplate.ForceUpdate {
		e.markUncertain(run)
	}
}

func (e *Engine) finishFromObservation(run *domain.Run, latest swarm.Task, saved []domain.RunTask) {
	for _, previous := range saved {
		if previous.ID != latest.ID && !previous.CreatedAt.Before(latest.CreatedAt) {
			// A later observation disappeared from Docker history. The slot is proven
			// quiet, but the latest task outcome cannot be corroborated.
			e.finish(run, domain.Finished, domain.Unknown, domain.ResolvedAutomatically)
			return
		}
	}
	e.finishFromTask(run, latest)
}

func (e *Engine) finishFromTask(run *domain.Run, task swarm.Task) {
	switch task.Status.State { //nolint:exhaustive // Other states cannot establish a terminal result.
	case swarm.TaskStateComplete:
		e.finish(run, domain.Finished, domain.Succeeded, "")
	case swarm.TaskStateFailed:
		e.finish(run, domain.Finished, domain.Failed, domain.TaskFailed)
	case swarm.TaskStateRejected:
		e.finish(run, domain.Finished, domain.Failed, domain.TaskRejected)
	case swarm.TaskStateShutdown:
		e.finish(run, domain.Finished, domain.Interrupted, domain.TaskShutdown)
	default:
		e.markUncertain(run)
	}
}

func (e *Engine) markConfirmed(run *domain.Run, tasks []swarm.Task) {
	for _, task := range tasks {
		if task.Status.State == swarm.TaskStateRunning {
			e.updateState(run, domain.Running, domain.Executing, "")
			return
		}
	}
	if run.Status != domain.Executing {
		e.updateState(run, domain.Dispatched, domain.Pending, "")
	}
}

func (e *Engine) markUncertain(run *domain.Run) {
	if run.Status != domain.Unknown {
		e.updateState(run, run.Stage, domain.Unknown, domain.TaskUncertain)
	}
}

func missingUnfinished(saved []domain.RunTask, observed observation) bool {
	for _, task := range saved {
		found := slices.ContainsFunc(observed.tasks, func(live swarm.Task) bool { return task.ID == live.ID })
		if !found && !observed.savedTerminal(task) {
			return true
		}
	}
	return false
}

func contradictsHistory(saved []domain.RunTask, current []swarm.Task) bool {
	for _, task := range current {
		idx := slices.IndexFunc(saved, func(previous domain.RunTask) bool { return previous.ID == task.ID })
		if idx < 0 {
			continue
		}
		old := saved[idx]
		changedTerminal := old.FinishedAt != nil &&
			(!terminalEvidence(task) || old.State != string(task.Status.State))
		if !task.CreatedAt.Equal(old.CreatedAt.Time) || (old.NodeID != "" && task.NodeID != old.NodeID) ||
			changedTerminal {
			return true
		}
	}
	return false
}

func (e *Engine) persistObservation(
	ctx context.Context, run domain.Run, previous domain.Status, tasks []domain.RunTask,
) error {
	firstUnknown := previous != domain.Unknown && run.Status == domain.Unknown && !run.EverUnknown
	run.EverUnknown = run.EverUnknown || run.Status == domain.Unknown
	err := e.store.WithinTransaction(ctx, func(ctx context.Context) error {
		if err := e.store.SaveRun(ctx, run); err != nil {
			return err
		}
		for _, task := range tasks {
			if err := e.store.SaveTask(ctx, task); err != nil {
				return err
			}
		}
		if err := e.updateCollection(ctx, run, len(tasks) != 0); err != nil {
			return err
		}
		return e.saveStartReceipt(ctx, run)
	})
	if err == nil && firstUnknown {
		e.reportUnknown(ctx, run)
	}
	return err
}

func (e *Engine) updateCollection(ctx context.Context, run domain.Run, tasksSaved bool) error {
	if !run.HoldsSlot {
		return e.store.CloseUnobservedCollection(ctx, run)
	}
	if tasksSaved {
		return e.store.RollupCollection(ctx, run.ID)
	}
	return nil
}
