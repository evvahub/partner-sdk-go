package evvapartner

import (
	"context"
	"sync"
	"time"
)

// CheckpointStore persists a consumer's position in the durable feed. Save is called only AFTER the handler of the
// event at that position returned nil, so a crash replays — never skips — work.
//
// Implementations must be safe for concurrent use. Use FileCheckpointStore for a single durable instance, or back the
// interface with your own database when several instances share a consumer (see README "Production").
//
// The server-side consumer groups are served — Events.GetCheckpoint and Events.CommitCheckpoint. Until then: one
// instance per ConsumerID, a database-backed store, or the two Events calls directly.
type CheckpointStore interface {
	// Load returns the saved cursor and whether one exists.
	Load(ctx context.Context, consumerID string) (cursor string, found bool, err error)
	// Save durably records cursor as the consumer's position.
	Save(ctx context.Context, consumerID, cursor string) error
}

// DedupStore remembers handled event ids so that an event delivered again (at-least-once, or through both realtime
// and the feed) is not handled twice.
//
// Implementations must be safe for concurrent use. The TTL should cover the longest redelivery window you expect — the
// feed's retention is the safe choice.
type DedupStore interface {
	// Seen reports whether eventID was marked and has not expired.
	Seen(ctx context.Context, eventID string) (bool, error)
	// Mark records eventID as handled for ttl.
	Mark(ctx context.Context, eventID string, ttl time.Duration) error
}

// DefaultDedupTTL matches the feed's default retention.
const DefaultDedupTTL = 7 * 24 * time.Hour

// ── IN-MEMORY (NOT DURABLE) ───────────────────────────────────────────────────────────────────────────────────────

// MemoryCheckpointStore keeps checkpoints in process memory.
//
// NOT DURABLE: everything is lost when the process exits, and the consumer then starts again from its configured
// start position. Use it for tests and throwaway scripts only.
type MemoryCheckpointStore struct {
	mu sync.Mutex
	m  map[string]string
}

// NewMemoryCheckpointStore returns an empty, NON-DURABLE checkpoint store.
func NewMemoryCheckpointStore() *MemoryCheckpointStore {
	return &MemoryCheckpointStore{m: map[string]string{}}
}

// Load implements CheckpointStore.
func (s *MemoryCheckpointStore) Load(_ context.Context, consumerID string) (string, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	c, ok := s.m[consumerID]
	return c, ok, nil
}

// Save implements CheckpointStore.
func (s *MemoryCheckpointStore) Save(_ context.Context, consumerID, cursor string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.m[consumerID] = cursor
	return nil
}

// MemoryDedupStore keeps handled event ids in process memory, bounded by a maximum number of entries.
//
// NOT DURABLE: after a restart every event is new again, so events redelivered after a restart are handled twice.
// It also forgets the oldest ids once full. It is the right default only for deduplicating the realtime/feed overlap
// within one process; pair a durable consumer with FileDedupStore or your own database.
type MemoryDedupStore struct {
	mu    sync.Mutex
	m     map[string]time.Time
	order []string // insertion order, for eviction
	max   int
	now   func() time.Time
}

// DefaultMemoryDedupEntries bounds a MemoryDedupStore created with max <= 0.
const DefaultMemoryDedupEntries = 100_000

// NewMemoryDedupStore returns a NON-DURABLE dedup store holding at most max ids (DefaultMemoryDedupEntries when
// max <= 0).
func NewMemoryDedupStore(max int) *MemoryDedupStore {
	if max <= 0 {
		max = DefaultMemoryDedupEntries
	}
	return &MemoryDedupStore{m: map[string]time.Time{}, max: max, now: time.Now}
}

// Seen implements DedupStore.
func (s *MemoryDedupStore) Seen(_ context.Context, eventID string) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	exp, ok := s.m[eventID]
	return ok && s.now().Before(exp), nil
}

// Mark implements DedupStore.
func (s *MemoryDedupStore) Mark(_ context.Context, eventID string, ttl time.Duration) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, exists := s.m[eventID]; !exists {
		s.order = append(s.order, eventID)
	}
	s.m[eventID] = s.now().Add(ttl)
	s.evict()
	return nil
}

// evict drops expired ids and then the oldest ones until the store is within its bound. Called with mu held.
func (s *MemoryDedupStore) evict() {
	if len(s.m) <= s.max {
		return
	}
	now := s.now()
	kept := s.order[:0]
	for _, id := range s.order {
		exp, ok := s.m[id]
		if !ok {
			continue
		}
		if !now.Before(exp) {
			delete(s.m, id)
			continue
		}
		kept = append(kept, id)
	}
	s.order = kept
	for len(s.m) > s.max && len(s.order) > 0 {
		delete(s.m, s.order[0])
		s.order = s.order[1:]
	}
	// Re-slice into a fresh array now and then so the dropped prefix can be garbage-collected.
	if cap(s.order) > 4*len(s.order)+1024 {
		s.order = append([]string(nil), s.order...)
	}
}
