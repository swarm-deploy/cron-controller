// Package sqlite provides the embedded SQLite schema migrations.
package sqlite

import "embed"

// FS contains the Goose migration files.
//
//go:embed *.sql
var FS embed.FS
