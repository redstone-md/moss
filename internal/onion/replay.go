package onion

import (
	"errors"
	"sync"

	sphinx "github.com/lightningnetwork/lightning-onion"
)

var errBatchUnsupported = errors.New("onion replay log does not support batches")

// replayLog is a bounded, concurrency-safe sphinx.ReplayLog. The library's
// MemoryReplayLog grows without limit, which a relay carrying call media
// would turn into a leak. This one remembers the most recent window of
// packets and forgets the oldest: a replay older than the window is accepted.
type replayLog struct {
	mu      sync.Mutex
	entries map[sphinx.HashPrefix]uint32
	order   []sphinx.HashPrefix
	next    int
	limit   int
}

func newReplayLog(limit int) *replayLog {
	return &replayLog{entries: make(map[sphinx.HashPrefix]uint32), limit: limit}
}

func (l *replayLog) Start() error { return nil }

func (l *replayLog) Stop() error { return nil }

func (l *replayLog) Get(hash *sphinx.HashPrefix) (uint32, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	value, ok := l.entries[*hash]
	if !ok {
		return 0, sphinx.ErrLogEntryNotFound
	}
	return value, nil
}

func (l *replayLog) Put(hash *sphinx.HashPrefix, value uint32) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if _, seen := l.entries[*hash]; seen {
		return sphinx.ErrReplayedPacket
	}
	l.remember(*hash, value)
	return nil
}

func (l *replayLog) Delete(hash *sphinx.HashPrefix) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	delete(l.entries, *hash)
	return nil
}

// PutBatch serves lightning-onion's batched transactions, which Moss never
// opens: packets are peeled one at a time through Put.
func (l *replayLog) PutBatch(*sphinx.Batch) (*sphinx.ReplaySet, error) {
	return nil, errBatchUnsupported
}

// remember stores one entry, evicting the oldest once the window is full.
// Callers hold l.mu.
func (l *replayLog) remember(hash sphinx.HashPrefix, value uint32) {
	if len(l.order) < l.limit {
		l.order = append(l.order, hash)
	} else {
		delete(l.entries, l.order[l.next])
		l.order[l.next] = hash
		l.next = (l.next + 1) % l.limit
	}
	l.entries[hash] = value
}
