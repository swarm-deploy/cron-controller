// Package storage owns the SQLite pools, process lock, and repositories.
package storage

import (
	"errors"
	"fmt"
	"os"

	"golang.org/x/sys/unix"
)

// ErrLockContention indicates that another controller owns the database lock.
var ErrLockContention = errors.New("controller database lock is held")

// Lock owns the exclusive advisory database lock until Close.
type Lock struct{ file *os.File }

// AcquireLock acquires the database lock without waiting for another process.
func AcquireLock(path string) (*Lock, error) {
	// #nosec G304 -- The database is operator-selected.
	file, err := os.OpenFile(path+".lock", os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return nil, fmt.Errorf("open controller lock: %w", err)
	}
	if err = unix.Flock(int(file.Fd()), unix.LOCK_EX|unix.LOCK_NB); err != nil {
		if errors.Is(err, unix.EWOULDBLOCK) || errors.Is(err, unix.EAGAIN) {
			err = ErrLockContention
		}
		return nil, errors.Join(fmt.Errorf("acquire controller lock: %w", err), file.Close())
	}
	return &Lock{file: file}, nil
}

// Close releases the lock. The lock file remains to preserve its inode.
func (l *Lock) Close() error {
	if err := l.file.Close(); err != nil {
		return fmt.Errorf("close controller lock: %w", err)
	}
	return nil
}
