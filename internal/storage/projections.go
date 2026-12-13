package storage

import (
	"context"
	"errors"

	"github.com/doug-martin/goqu/v9"

	"github.com/swarm-deploy/cron-controller/internal/domain"
)

// SaveProjections inserts a small batch with its typed field index and enforces a per-run quota.
// It reports quota exhaustion only for a new projection, so retry duplicates never consume quota.
func (s *Store) SaveProjections(
	ctx context.Context, runID string, batch []domain.Projection, maxArtifacts int,
) (bool, error) {
	full := false
	err := s.WithinTransaction(ctx, func(ctx context.Context) error {
		var count int
		query := dialect.From(artifactsTable).Select(goqu.COUNT("*")).Where(goqu.C("run_id").Eq(runID))
		if err := s.one(ctx, &count, query); err != nil {
			return err
		}
		for _, projection := range batch {
			added, err := s.saveProjection(ctx, projection, count < maxArtifacts)
			if err != nil {
				return err
			}
			if added {
				count++
			}
			if !added && count >= maxArtifacts {
				duplicate, lookupErr := s.hasProjection(ctx, projection.Artifact)
				if lookupErr != nil {
					return lookupErr
				}
				full = full || !duplicate
			}
		}
		return nil
	})
	return full, err
}

func (s *Store) hasProjection(ctx context.Context, artifact domain.Artifact) (bool, error) {
	var id string
	err := s.one(ctx, &id, dialect.From(artifactsTable).Select("artifact_id").Where(
		goqu.Ex{"task_id": artifact.TaskID, "dedup_key": artifact.DedupKey}))
	if errors.Is(err, ErrNotFound) {
		return false, nil
	}
	return err == nil, err
}

func (s *Store) saveProjection(ctx context.Context, projection domain.Projection, room bool) (bool, error) {
	if !room {
		return false, nil
	}
	duplicate, err := s.hasProjection(ctx, projection.Artifact)
	if err != nil || duplicate {
		return false, err
	}
	insert := dialect.Insert(artifactsTable).Rows(projection.Artifact).Prepared(true)
	if insertErr := s.exec(ctx, insert); insertErr != nil {
		return false, insertErr
	}
	return true, s.exec(ctx, dialect.Insert(fieldsTable).Rows(projection.Fields).Prepared(true))
}
