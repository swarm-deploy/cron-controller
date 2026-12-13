package domain

import (
	"database/sql/driver"
	"fmt"
	"time"
)

// Timestamp wraps UTC time and encodes it in a fixed-width, SQLite-sortable format.
type Timestamp struct {
	// Time is the UTC instant.
	time.Time
}

const timestampFormat = "2006-01-02T15:04:05.000000000Z"

// At constructs a UTC timestamp.
func At(t time.Time) Timestamp { return Timestamp{Time: t.UTC()} }

// Value encodes the UTC timestamp for SQLite.
func (t Timestamp) Value() (driver.Value, error) { return t.UTC().Format(timestampFormat), nil }

// Scan decodes a SQLite UTC timestamp.
func (t *Timestamp) Scan(src any) error {
	value, ok := src.(string)
	if !ok {
		return fmt.Errorf("scan UTC timestamp: expected text, got %T", src)
	}
	parsed, err := time.Parse(time.RFC3339Nano, value)
	if err != nil {
		return fmt.Errorf("scan UTC timestamp: %w", err)
	}
	*t = At(parsed)
	return nil
}
