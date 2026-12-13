package storage

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"path/filepath"

	txsqlx "github.com/Thiht/transactor/sqlx"
	"github.com/jmoiron/sqlx"
	"github.com/pressly/goose/v3"
	_ "modernc.org/sqlite" // Register the SQLite database/sql driver.

	migrations "github.com/swarm-deploy/cron-controller/migrations/sqlite"
)

// Store owns the connection pools and repository operations.
type Store struct {
	reader *sqlx.DB
	writer *sqlx.DB
	get    txsqlx.DBGetter
	tx     *txsqlx.Transactor
}

const readerConnections = 4

// Open opens the SQLite pools and migrates the database. The caller must hold its process lock.
func Open(ctx context.Context, path string) (*Store, error) {
	fullPath, err := filepath.Abs(path)
	if err != nil {
		return nil, fmt.Errorf("resolve database path: %w", err)
	}
	writer, err := openPool(ctx, fullPath, true, 1)
	if err != nil {
		return nil, err
	}
	if err = migrate(ctx, writer); err != nil {
		return nil, errors.Join(err, writer.Close())
	}
	reader, err := openPool(ctx, fullPath, false, readerConnections)
	if err != nil {
		return nil, errors.Join(err, writer.Close())
	}
	tx, get := txsqlx.NewTransactor(writer, txsqlx.NestedTransactionsNone)
	return &Store{reader: reader, writer: writer, tx: tx, get: get}, nil
}

func openPool(ctx context.Context, path string, write bool, count int) (*sqlx.DB, error) {
	params := url.Values{"_pragma": {"busy_timeout(5000)", "foreign_keys(1)", "synchronous(FULL)"}}
	if write {
		params.Add("_pragma", "journal_mode(WAL)")
		params.Set("_txlock", "immediate")
	} else {
		params.Set("mode", "ro")
	}
	dsn := (&url.URL{Scheme: "file", Path: path, RawQuery: params.Encode()}).String()
	db, err := sqlx.Open("sqlite", dsn)
	if err != nil {
		return nil, fmt.Errorf("open SQLite pool: %w", err)
	}
	db.SetMaxOpenConns(count)
	db.SetMaxIdleConns(count)
	if err = db.PingContext(ctx); err != nil {
		return nil, errors.Join(fmt.Errorf("ping SQLite pool: %w", err), db.Close())
	}
	return db, nil
}

func migrate(ctx context.Context, writer *sqlx.DB) error {
	provider, err := goose.NewProvider(
		goose.DialectSQLite3, writer.DB, migrations.FS,
		goose.WithDisableGlobalRegistry(true), goose.WithLogger(goose.NopLogger()),
	)
	if err != nil {
		return fmt.Errorf("initialize Goose migrations: %w", err)
	}
	if _, err = provider.Up(ctx); err != nil {
		return fmt.Errorf("apply SQLite migrations: %w", err)
	}
	return nil
}

// Close releases both database pools.
func (s *Store) Close() error { return errors.Join(s.reader.Close(), s.writer.Close()) }

// WithinTransaction runs fn in the context of a single immediate SQLite transaction.
func (s *Store) WithinTransaction(ctx context.Context, fn func(context.Context) error) error {
	if s.tx.IsWithinTransaction(ctx) {
		return fn(ctx)
	}
	return s.tx.WithinTransaction(ctx, fn)
}

func (s *Store) read(ctx context.Context) txsqlx.DB {
	if s.tx.IsWithinTransaction(ctx) {
		return s.get(ctx)
	}
	return s.reader
}
