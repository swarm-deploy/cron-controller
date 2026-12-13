package storage

import (
	"context"
	"database/sql"
	"errors"
	"fmt"

	"github.com/doug-martin/goqu/v9"
	_ "github.com/doug-martin/goqu/v9/dialect/sqlite3" // Register the SQLite SQL builder.
)

// ErrNotFound indicates that no matching row exists.
var ErrNotFound = errors.New("record not found")

var dialect = goqu.Dialect("sqlite3")

type query interface {
	// ToSQL renders SQL and its ordered bound arguments.
	ToSQL() (string, []any, error)
}

func (s *Store) one(ctx context.Context, dest any, ds *goqu.SelectDataset) error {
	stmt, args, err := ds.Prepared(true).ToSQL()
	if err != nil {
		return fmt.Errorf("build SQLite lookup: %w", err)
	}
	err = s.read(ctx).GetContext(ctx, dest, stmt, args...)
	if errors.Is(err, sql.ErrNoRows) {
		return ErrNotFound
	}
	if err != nil {
		return fmt.Errorf("query SQLite row: %w", err)
	}
	return nil
}

func (s *Store) many(ctx context.Context, dest any, ds *goqu.SelectDataset) error {
	stmt, args, err := ds.Prepared(true).ToSQL()
	if err != nil {
		return fmt.Errorf("build SQLite query: %w", err)
	}
	if err = s.read(ctx).SelectContext(ctx, dest, stmt, args...); err != nil {
		return fmt.Errorf("query SQLite rows: %w", err)
	}
	return nil
}

func (s *Store) exec(ctx context.Context, ds query) error {
	stmt, args, err := ds.ToSQL()
	if err != nil {
		return fmt.Errorf("build SQLite mutation: %w", err)
	}
	if _, err = s.get(ctx).ExecContext(ctx, stmt, args...); err != nil {
		return fmt.Errorf("execute SQLite mutation: %w", err)
	}
	return nil
}
