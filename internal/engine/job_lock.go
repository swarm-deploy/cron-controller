package engine

import "sync"

type jobLockEntry struct {
	mu   sync.Mutex
	refs int
}

type jobLocker struct {
	mu      sync.Mutex
	entries map[string]*jobLockEntry
}

func newJobLocker() *jobLocker {
	return &jobLocker{entries: make(map[string]*jobLockEntry)}
}

func (l *jobLocker) lock(jobID string) func() {
	l.mu.Lock()
	entry := l.entries[jobID]
	if entry == nil {
		entry = &jobLockEntry{}
		l.entries[jobID] = entry
	}
	entry.refs++
	l.mu.Unlock()

	entry.mu.Lock()
	return func() {
		entry.mu.Unlock()
		l.mu.Lock()
		entry.refs--
		if entry.refs == 0 && l.entries[jobID] == entry {
			delete(l.entries, jobID)
		}
		l.mu.Unlock()
	}
}
