package storage

import (
	"context"

	"github.com/doug-martin/goqu/v9"
	"github.com/doug-martin/goqu/v9/exp"

	"github.com/swarm-deploy/cron-controller/internal/domain"
)

// FieldFilter selects artifacts containing one exact typed field.
type FieldFilter struct {
	// Name is the projected output field name.
	Name string
	// Type is the original scalar type.
	Type string
	// Value is the canonical scalar text.
	Value string
}

// HistoryFilter selects the job scope and the run observation window.
type HistoryFilter struct {
	// JobID limits results to the stable job identifier.
	JobID string
	// StackName limits results to the exact Swarm stack name.
	StackName string
	// ServiceName limits results to the exact Swarm service name.
	ServiceName string
	// Statuses limits results to these execution outcomes.
	Statuses []string
	// Sources limits results to these trigger sources.
	Sources []string
	// From is the inclusive creation time.
	From *domain.Timestamp
	// To is the exclusive creation time.
	To *domain.Timestamp
}

// Position identifies one row in timestamp-then-ID order.
type Position struct {
	// At is the timestamp used to order the row.
	At domain.Timestamp
	// ID breaks timestamp ties.
	ID string
}

// Coverage summarizes observation completeness before artifact filtering.
type Coverage struct {
	// IncompleteObservations counts runs with uncertain or incomplete observations.
	IncompleteObservations int64 `db:"incomplete_observations"`
	// PendingCollections counts runs still awaiting collection.
	PendingCollections int64 `db:"pending_collections"`
	// LastIncompleteAt is the time of the latest incomplete observation.
	LastIncompleteAt *domain.Timestamp `db:"last_incomplete_at"`
	// UnmappedJobs counts jobs with mapping errors or no current binding.
	UnmappedJobs int64 `db:"unmapped_jobs"`
}

const createdColumn = "created_at_utc"

func runEventAt() exp.SQLFunctionExpression {
	runs := goqu.T(runsTable)
	return goqu.COALESCE(runs.Col("scheduled_at_utc"), runs.Col(createdColumn))
}

// History returns a keyset page of runs ordered newest first.
func (s *Store) History(
	ctx context.Context, filter HistoryFilter, field *FieldFilter, after *Position, limit int,
) ([]domain.Run, error) {
	runs := goqu.T(runsTable)
	eventAt := runEventAt()
	ds := runScope(filter)
	if field != nil {
		ds = ds.Where(goqu.L("EXISTS ?", withField(field).Where(goqu.C("run_id").Eq(runs.Col("run_id")))))
	}
	if after != nil {
		ds = ds.Where(goqu.Or(eventAt.Lt(after.At),
			goqu.And(eventAt.Eq(after.At), runs.Col("run_id").Lt(after.ID))))
	}
	var result []domain.Run
	// The API bounds the page length before calling the repository.
	err := s.many(ctx, &result, ds.Order(eventAt.Desc(), runs.Col("run_id").Desc()).
		Limit(uint(max(0, limit))))
	return result, err
}

func jobScope(filter HistoryFilter) *goqu.SelectDataset {
	ds := dialect.From(jobsTable)
	if filter.JobID != "" {
		ds = ds.Where(goqu.C("job_id").Eq(filter.JobID))
	}
	if filter.StackName != "" {
		ds = ds.Where(goqu.C("stack_name").Eq(filter.StackName))
	}
	if filter.ServiceName != "" {
		ds = ds.Where(goqu.C("service_name").Eq(filter.ServiceName))
	}
	return ds
}

func runScope(filter HistoryFilter) *goqu.SelectDataset {
	ds := dialect.From(runsTable).Where(goqu.T(runsTable).Col("job_id").In(jobScope(filter).Select("job_id")))
	return applyRunFilters(ds, filter)
}

func applyRunFilters(ds *goqu.SelectDataset, filter HistoryFilter) *goqu.SelectDataset {
	runs := goqu.T(runsTable)
	if len(filter.Statuses) != 0 {
		ds = ds.Where(runs.Col("status").In(filter.Statuses))
	}
	if len(filter.Sources) != 0 {
		ds = ds.Where(runs.Col("trigger_source").In(filter.Sources))
	}
	eventAt := runEventAt()
	if filter.From != nil {
		ds = ds.Where(eventAt.Gte(*filter.From))
	}
	if filter.To != nil {
		ds = ds.Where(eventAt.Lt(*filter.To))
	}
	return ds
}

func withField(field *FieldFilter) *goqu.SelectDataset {
	return dialect.From(fieldsTable).Select("artifact_id").Where(goqu.Ex{
		"field_name": field.Name, "field_type": field.Type, "field_value_text": field.Value,
	})
}

// HistoryCoverage computes coverage over the scoped runs independently of the artifact filter.
func (s *Store) HistoryCoverage(ctx context.Context, filter HistoryFilter) (Coverage, error) {
	incomplete := goqu.Or(goqu.C("status").Eq(domain.Unknown),
		goqu.C(collectionColumn).In(domain.CollectionUnavailable, domain.CollectionPartial, domain.CollectionInvalid))
	pending := goqu.C(collectionColumn).Eq(domain.CollectionPending)
	ds := runScope(filter).Select(
		goqu.COUNT(goqu.Case().When(incomplete, 1)).As("incomplete_observations"),
		goqu.COUNT(goqu.Case().When(pending, 1)).As("pending_collections"),
		goqu.MAX(goqu.Case().When(goqu.Or(incomplete, pending), goqu.C("updated_at_utc"))).As("last_incomplete_at"),
	)
	var result Coverage
	if err := s.one(ctx, &result, ds); err != nil {
		return result, err
	}
	unmappedRun := applyRunFilters(
		dialect.From(runsTable).Select(goqu.V(1)).Where(
			goqu.T(runsTable).Col("job_id").Eq(goqu.T(jobsTable).Col("job_id")),
			goqu.T(runsTable).Col(collectionColumn).In(domain.CollectionDisabled, domain.CollectionInvalid),
		),
		filter,
	)
	err := s.one(ctx, &result.UnmappedJobs, jobScope(filter).Select(goqu.COUNT("*")).Where(
		goqu.Or(goqu.C("mapping_error").IsNotNull(), goqu.C("current_service_id").IsNull(),
			goqu.L("EXISTS ?", unmappedRun))))
	return result, err
}

// ScheduleGaps returns schedule audit gaps that intersect the requested interval.
func (s *Store) ScheduleGaps(ctx context.Context, filter HistoryFilter) ([]domain.AuditEvent, error) {
	if filter.From != nil && filter.To != nil && filter.From.Equal(filter.To.Time) {
		return []domain.AuditEvent{}, nil
	}
	ds := dialect.From(auditTable).Where(goqu.C("job_id").In(jobScope(filter).Select("job_id")),
		goqu.C("gap_from_utc").IsNotNull(), goqu.C("gap_to_utc").IsNotNull())
	if filter.From != nil {
		ds = ds.Where(goqu.C("gap_to_utc").Gte(*filter.From))
	}
	if filter.To != nil {
		ds = ds.Where(goqu.C("gap_from_utc").Lt(*filter.To))
	}
	var gaps []domain.AuditEvent
	err := s.many(ctx, &gaps, ds.Order(goqu.C("gap_from_utc").Asc(), goqu.C("event_id").Asc()))
	return gaps, err
}

// LatestRun returns the latest recorded run for a job, optionally restricted to successful runs.
func (s *Store) LatestRun(ctx context.Context, jobID string, successOnly bool) (domain.Run, error) {
	ds := dialect.From(runsTable).Where(goqu.C("job_id").Eq(jobID))
	if successOnly {
		ds = ds.Where(goqu.C("status").Eq(domain.Succeeded))
	}
	var result domain.Run
	err := s.one(ctx, &result, ds.Order(runEventAt().Desc(), goqu.C("run_id").Desc()).Limit(1))
	return result, err
}

// Reruns returns the runs linked to the requested parent run.
func (s *Store) Reruns(ctx context.Context, runID string) ([]domain.Run, error) {
	var result []domain.Run
	err := s.many(ctx, &result, dialect.From(runsTable).Where(goqu.C("rerun_of").Eq(runID)).
		Order(goqu.C(createdColumn).Desc(), goqu.C("run_id").Desc()))
	return result, err
}

// Artifacts returns a keyset page of projections in ascending observation order.
func (s *Store) Artifacts(
	ctx context.Context, runID string, field *FieldFilter, after *Position, limit int,
) ([]domain.Artifact, error) {
	const observed = "observed_at_utc"
	table := goqu.T(artifactsTable)
	ds := dialect.From(table).Where(table.Col("run_id").Eq(runID))
	if field != nil {
		ds = ds.Where(goqu.L("EXISTS ?", withField(field).Where(goqu.C("artifact_id").Eq(table.Col("artifact_id")),
			goqu.C("run_id").Eq(table.Col("run_id")))))
	}
	if after != nil {
		ds = ds.Where(goqu.Or(table.Col(observed).Gt(after.At),
			goqu.And(table.Col(observed).Eq(after.At), table.Col("artifact_id").Gt(after.ID))))
	}
	var page []domain.Artifact
	err := s.many(ctx, &page, ds.Order(table.Col(observed).Asc(), table.Col("artifact_id").Asc()).
		Limit(uint(max(0, limit))))
	return page, err
}

// FirstArtifactsByRun returns a bounded first page for each of the supplied run IDs.
func (s *Store) FirstArtifactsByRun(
	ctx context.Context, runIDs []string, limit int,
) (map[string][]domain.Artifact, error) {
	pages := make(map[string][]domain.Artifact, len(runIDs))
	if len(runIDs) == 0 {
		return pages, nil
	}
	runID, observed, artifactID := goqu.C("run_id"), goqu.C("observed_at_utc"), goqu.C("artifact_id")
	// The SQLite dialect in goqu does not expose window functions.
	rank := goqu.L("ROW_NUMBER() OVER (PARTITION BY ? ORDER BY ?, ?)", runID, observed, artifactID).As("artifact_rank")
	ranked := dialect.From(artifactsTable).Select(goqu.Star(), rank).Where(runID.In(runIDs))
	ds := dialect.From(ranked.As("ranked_artifacts")).
		Select(artifactID, runID, "task_id", observed, "stream", "dedup_key", "fields_json", "sanitized_source").
		Where(goqu.C("artifact_rank").Lte(limit)).Order(runID.Asc(), observed.Asc(), artifactID.Asc())
	var artifacts []domain.Artifact
	if err := s.many(ctx, &artifacts, ds); err != nil {
		return nil, err
	}
	for _, artifact := range artifacts {
		pages[artifact.RunID] = append(pages[artifact.RunID], artifact)
	}
	return pages, nil
}

// ArtifactOutputFields returns the distinct indexed output field names for a run.
func (s *Store) ArtifactOutputFields(ctx context.Context, runID string) ([]string, error) {
	var names []string
	err := s.many(ctx, &names, dialect.From(fieldsTable).Select("field_name").Distinct().Where(goqu.C("run_id").Eq(runID)))
	return names, err
}
