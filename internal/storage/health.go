package storage

import (
	"context"

	"github.com/doug-martin/goqu/v9"
)

// CheckWritable verifies that SQLite accepts a write against the main database.
func (s *Store) CheckWritable(ctx context.Context) error {
	return s.exec(ctx, dialect.Update("controller_meta").Set(goqu.Record{"cluster_id": goqu.C("cluster_id")}).
		Where(goqu.C("id").Eq(1)).Prepared(true))
}
