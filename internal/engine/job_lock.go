package engine

import "sync"

type keyLockEntry struct {
	mu   sync.Mutex
	refs int
}

type keyLocker struct {
	mu      sync.Mutex
	entries map[string]*keyLockEntry
}

func newKeyLocker() *keyLocker {
	return &keyLocker{entries: make(map[string]*keyLockEntry)}
}

func (l *keyLocker) lock(key string) func() {
	l.mu.Lock()
	entry := l.entries[key]
	if entry == nil {
		entry = &keyLockEntry{}
		l.entries[key] = entry
	}
	entry.refs++
	l.mu.Unlock()

	entry.mu.Lock()
	return func() {
		entry.mu.Unlock()
		l.mu.Lock()
		entry.refs--
		if entry.refs == 0 && l.entries[key] == entry {
			delete(l.entries, key)
		}
		l.mu.Unlock()
	}
}
