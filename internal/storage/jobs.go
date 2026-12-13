package storage

import (
	"context"
	"errors"
	"time"

	"github.com/doug-martin/goqu/v9"

	"github.com/swarm-deploy/cron-controller/internal/domain"
)

const jobsTable = "jobs"

// ErrClusterMismatch indicates that the database belongs to another Swarm.
var ErrClusterMismatch = errors.New("database is bound to another Swarm cluster")

// BindCluster binds a new database to its first Swarm or verifies its existing binding.
func (s *Store) BindCluster(ctx context.Context, clusterID string, now time.Time) error {
	if clusterID == "" {
		return errors.New("cannot bind an empty Swarm cluster ID")
	}
	return s.WithinTransaction(ctx, func(ctx context.Context) error {
		const meta = "controller_meta"
		var bound string
		err := s.one(ctx, &bound, dialect.From(meta).Select("cluster_id").Where(goqu.C("id").Eq(1)))
		switch {
		case errors.Is(err, ErrNotFound):
			values := goqu.Record{"id": 1, "cluster_id": clusterID, "bound_at_utc": domain.At(now)}
			return s.exec(ctx, dialect.Insert(meta).Rows(values).Prepared(true))
		case err != nil:
			return err
		case bound != clusterID:
			return ErrClusterMismatch
		default:
			return nil
		}
	})
}

// Job retrieves a job by its stable ID.
func (s *Store) Job(ctx context.Context, id string) (domain.Job, error) {
	var job domain.Job
	err := s.one(ctx, &job, dialect.From(jobsTable).Where(goqu.C("job_id").Eq(id)))
	return job, err
}

// JobIDByServiceID retrieves the job ID bound to the exact Swarm service incarnation.
func (s *Store) JobIDByServiceID(ctx context.Context, serviceID string) (string, error) {
	var jobID string
	ds := dialect.From(jobsTable).Select("job_id").Where(goqu.C("current_service_id").Eq(serviceID))
	err := s.one(ctx, &jobID, ds)
	return jobID, err
}

// Jobs lists all tracked jobs, including removed and invalid services.
func (s *Store) Jobs(ctx context.Context) ([]domain.Job, error) {
	var jobs []domain.Job
	err := s.many(ctx, &jobs, dialect.From(jobsTable).Order(goqu.C("service_name").Asc()))
	return jobs, err
}

// DueJobs lists jobs whose saved occurrence has arrived.
func (s *Store) DueJobs(ctx context.Context, now time.Time) ([]domain.Job, error) {
	var jobs []domain.Job
	ds := dialect.From(jobsTable).Where(goqu.Ex{
		"active": true, "next_due_at_utc": goqu.Op{"lte": domain.At(now)},
	}).Order(goqu.C("next_due_at_utc").Asc(), goqu.C("job_id").Asc())
	err := s.many(ctx, &jobs, ds)
	return jobs, err
}

// InsertJob records a newly discovered job.
func (s *Store) InsertJob(ctx context.Context, job domain.Job) error {
	return s.exec(ctx, dialect.Insert(jobsTable).Rows(job).Prepared(true))
}

// SaveJob replaces a job's saved schedule and discovery state.
func (s *Store) SaveJob(ctx context.Context, job domain.Job) error {
	return s.exec(ctx, dialect.Update(jobsTable).Set(job).Where(goqu.C("job_id").Eq(job.ID)).Prepared(true))
}
