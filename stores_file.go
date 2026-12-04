package evvapartner

import (
	"bufio"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"
)

// ── FILE-BASED, DURABLE ───────────────────────────────────────────────────────────────────────────────────────────
//
// For ONE process on one machine with a persistent disk. Several processes must not share these files: there is no
// cross-process lock (it would not be portable), and two writers would lose each other's updates. Several instances
// need a shared database behind the same interfaces (README "Production").

// FileCheckpointStore keeps one small JSON file per consumer in a directory. Every Save is atomic and durable: the
// file is written to a temporary name, fsynced, renamed over the old one, and the directory is fsynced, so a crash
// leaves either the old or the new checkpoint — never a torn one.
type FileCheckpointStore struct {
	dir string
	mu  sync.Mutex
}

// NewFileCheckpointStore creates dir (0700) if needed.
func NewFileCheckpointStore(dir string) (*FileCheckpointStore, error) {
	if dir == "" {
		return nil, errors.New("evvapartner: checkpoint directory is required")
	}
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, fmt.Errorf("evvapartner: creating checkpoint directory: %w", err)
	}
	return &FileCheckpointStore{dir: dir}, nil
}

type checkpointFile struct {
	ConsumerID string    `json:"consumerId"`
	Cursor     string    `json:"cursor"`
	SavedAt    time.Time `json:"savedAt"`
}

func (s *FileCheckpointStore) path(consumerID string) string {
	sum := sha256.Sum256([]byte(consumerID))
	return filepath.Join(s.dir, "checkpoint-"+hex.EncodeToString(sum[:16])+".json")
}

// Load implements CheckpointStore.
func (s *FileCheckpointStore) Load(_ context.Context, consumerID string) (string, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	b, err := os.ReadFile(s.path(consumerID))
	if errors.Is(err, os.ErrNotExist) {
		return "", false, nil
	}
	if err != nil {
		return "", false, err
	}
	var f checkpointFile
	if err := json.Unmarshal(b, &f); err != nil {
		return "", false, fmt.Errorf("evvapartner: corrupt checkpoint file %s: %w", s.path(consumerID), err)
	}
	if f.ConsumerID != consumerID {
		return "", false, fmt.Errorf("evvapartner: checkpoint file %s belongs to another consumer", s.path(consumerID))
	}
	return f.Cursor, true, nil
}

// Save implements CheckpointStore.
func (s *FileCheckpointStore) Save(_ context.Context, consumerID, cursor string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	b, err := json.Marshal(checkpointFile{ConsumerID: consumerID, Cursor: cursor, SavedAt: time.Now().UTC()})
	if err != nil {
		return err
	}
	return writeFileAtomic(s.path(consumerID), b)
}

func writeFileAtomic(path string, data []byte) error {
	dir := filepath.Dir(path)
	tmp, err := os.CreateTemp(dir, ".tmp-*")
	if err != nil {
		return err
	}
	tmpName := tmp.Name()
	defer func() { _ = os.Remove(tmpName) }() // no-op after a successful rename
	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	if err := os.Chmod(tmpName, 0o600); err != nil {
		return err
	}
	if err := os.Rename(tmpName, path); err != nil {
		return err
	}
	syncDir(dir)
	return nil
}

// syncDir makes a rename durable on POSIX file systems. Platforms that cannot fsync a directory are ignored.
func syncDir(dir string) {
	d, err := os.Open(dir)
	if err != nil {
		return
	}
	_ = d.Sync()
	_ = d.Close()
}

// FileDedupStore is a durable dedup store: an append-only log of `<expiry-unix-ms> <escaped event id>` lines, loaded
// into memory on open and compacted (expired entries dropped, file rewritten atomically) when it grows. Each Mark is
// fsynced before it returns (set SyncEveryMark to false to trade that for throughput). A torn last line after a crash
// is skipped on the next open.
type FileDedupStore struct {
	// SyncEveryMark fsyncs the log on every Mark. Default true.
	SyncEveryMark bool

	path      string
	mu        sync.Mutex
	f         *os.File
	seen      map[string]time.Time
	appended  int
	compacted time.Time
	now       func() time.Time
	closed    bool
}

// OpenFileDedupStore opens (creating if needed, 0600) the log at path.
func OpenFileDedupStore(path string) (*FileDedupStore, error) {
	if path == "" {
		return nil, errors.New("evvapartner: dedup file path is required")
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return nil, err
	}
	s := &FileDedupStore{SyncEveryMark: true, path: path, seen: map[string]time.Time{}, now: time.Now}
	if err := s.load(); err != nil {
		return nil, err
	}
	if err := s.compact(); err != nil {
		return nil, err
	}
	return s, nil
}

func (s *FileDedupStore) load() error {
	f, err := os.Open(s.path)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	defer f.Close()
	now := s.now()
	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 0, 64<<10), 1<<20)
	for sc.Scan() {
		line := sc.Text()
		sp := strings.IndexByte(line, ' ')
		if sp <= 0 {
			continue
		}
		ms, err := strconv.ParseInt(line[:sp], 10, 64)
		if err != nil {
			continue
		}
		id, err := url.QueryUnescape(line[sp+1:])
		if err != nil || id == "" {
			continue
		}
		exp := time.UnixMilli(ms)
		if now.Before(exp) {
			s.seen[id] = exp
		}
	}
	return sc.Err()
}

// compact rewrites the log with only live entries and reopens it for appending. Called with mu held (or before use).
func (s *FileDedupStore) compact() error {
	if s.f != nil {
		_ = s.f.Close()
		s.f = nil
	}
	now := s.now()
	var b strings.Builder
	for id, exp := range s.seen {
		if !now.Before(exp) {
			delete(s.seen, id)
			continue
		}
		b.WriteString(strconv.FormatInt(exp.UnixMilli(), 10))
		b.WriteByte(' ')
		b.WriteString(url.QueryEscape(id))
		b.WriteByte('\n')
	}
	if err := writeFileAtomic(s.path, []byte(b.String())); err != nil {
		return err
	}
	f, err := os.OpenFile(s.path, os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		return err
	}
	s.f = f
	s.appended = 0
	s.compacted = now
	return nil
}

// Seen implements DedupStore.
func (s *FileDedupStore) Seen(_ context.Context, eventID string) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	exp, ok := s.seen[eventID]
	return ok && s.now().Before(exp), nil
}

// Mark implements DedupStore.
func (s *FileDedupStore) Mark(_ context.Context, eventID string, ttl time.Duration) error {
	if eventID == "" {
		return errors.New("evvapartner: empty event id")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return errors.New("evvapartner: dedup store is closed")
	}
	exp := s.now().Add(ttl)
	line := strconv.FormatInt(exp.UnixMilli(), 10) + " " + url.QueryEscape(eventID) + "\n"
	if _, err := s.f.WriteString(line); err != nil {
		return err
	}
	if s.SyncEveryMark {
		if err := s.f.Sync(); err != nil {
			return err
		}
	}
	s.seen[eventID] = exp
	s.appended++
	// Compact when the log is mostly superseded lines, or hourly so expired ids leave memory and disk.
	if (s.appended > 1024 && s.appended > 2*len(s.seen)) || s.now().Sub(s.compacted) > time.Hour {
		return s.compact()
	}
	return nil
}

// Close flushes and closes the log.
func (s *FileDedupStore) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil
	}
	s.closed = true
	if err := s.f.Sync(); err != nil {
		_ = s.f.Close()
		return err
	}
	return s.f.Close()
}
