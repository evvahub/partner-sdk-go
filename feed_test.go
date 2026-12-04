package evvapartner

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

// feedServer serves GET /partner/v1/events from an in-memory log: cursor of event i is "c<i>".
type feedServer struct {
	mu       sync.Mutex
	events   []map[string]any
	expired  map[string]bool
	requests []string
}

func newFeedServer(m *mockAPI, n int) *feedServer {
	f := &feedServer{expired: map[string]bool{}}
	for i := 1; i <= n; i++ {
		f.append()
	}
	m.handle("GET", opListEvents.Path, f.serve)
	return f
}

func (f *feedServer) append() string {
	f.mu.Lock()
	defer f.mu.Unlock()
	i := len(f.events) + 1
	id := fmt.Sprintf("e%d", i)
	f.events = append(f.events, map[string]any{
		"eventId": id, "type": EventMessageReceived, "schemaVersion": 1,
		"occurredAt": "2026-12-01T10:00:00.000Z", "publishedAt": "2026-12-01T10:00:00.100Z",
		"applicationId": testAppID, "agencyId": "ag1", "creatorId": "cr1", "conversationId": "cv1",
		"cursor": fmt.Sprintf("c%d", i), "data": map[string]any{"messageId": fmt.Sprintf("m%d", i), "conversationId": "cv1"},
	})
	return id
}

func (f *feedServer) serve(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	defer f.mu.Unlock()
	after := r.URL.Query().Get("after")
	f.requests = append(f.requests, after)
	if f.expired[after] {
		writeJSON(w, 410, map[string]any{"code": CodeCursorExpired, "error": "cursor expired"})
		return
	}
	start := 0
	if after != "" {
		n, err := strconv.Atoi(strings.TrimPrefix(after, "c"))
		if err != nil {
			writeJSON(w, 400, map[string]any{"code": "INVALID_CURSOR", "error": "bad cursor"})
			return
		}
		start = n
	}
	limit, _ := strconv.Atoi(r.URL.Query().Get("limit"))
	if limit <= 0 {
		limit = 100
	}
	end := min(start+limit, len(f.events))
	page := []map[string]any{}
	if start < len(f.events) {
		page = f.events[start:end]
	}
	next := after
	if len(page) > 0 {
		next = page[len(page)-1]["cursor"].(string)
	}
	writeJSON(w, 200, map[string]any{"items": page, "nextCursor": next, "hasMore": end < len(f.events)})
}

// recordingHandler records handled event ids and can be told to fail or block for specific ids.
type recordingHandler struct {
	mu      sync.Mutex
	handled []string
	calls   map[string]int
	fail    map[string]bool
	block   map[string]chan struct{}
	started chan string
}

func newRecordingHandler() *recordingHandler {
	return &recordingHandler{calls: map[string]int{}, fail: map[string]bool{}, block: map[string]chan struct{}{}, started: make(chan string, 100)}
}

func (h *recordingHandler) handle(ctx context.Context, ev *Event) error {
	h.mu.Lock()
	h.calls[ev.EventID]++
	fail := h.fail[ev.EventID]
	block := h.block[ev.EventID]
	h.mu.Unlock()
	h.started <- ev.EventID
	if block != nil {
		<-block
		if ctx.Err() != nil {
			return ctx.Err() // the handler's context must still be alive after a graceful stop
		}
	}
	if fail {
		return errors.New("handler failure")
	}
	h.mu.Lock()
	h.handled = append(h.handled, ev.EventID)
	h.mu.Unlock()
	return nil
}

func (h *recordingHandler) ids() string {
	h.mu.Lock()
	defer h.mu.Unlock()
	return strings.Join(h.handled, ",")
}

func newFeedConsumer(t *testing.T, c *Client, h *recordingHandler, mutate func(*FeedConfig)) (*FeedConsumer, *MemoryCheckpointStore) {
	t.Helper()
	store := NewMemoryCheckpointStore()
	cfg := FeedConfig{ConsumerID: "bot", Checkpoints: store, Handler: h.handle, BatchSize: 2, PollInterval: 10 * time.Millisecond}
	if mutate != nil {
		mutate(&cfg)
	}
	f, err := c.NewFeedConsumer(cfg)
	if err != nil {
		t.Fatal(err)
	}
	return f, store
}

func TestFeedCheckpointIsSavedOnlyAfterTheHandler(t *testing.T) {
	m := newMockAPI(t)
	newFeedServer(m, 5)
	c, _ := m.newTestClient(t, nil)
	h := newRecordingHandler()
	h.fail["e3"] = true
	f, store := newFeedConsumer(t, c, h, func(cfg *FeedConfig) { cfg.MaxHandlerAttempts = 2 })
	err := f.Run(ctxTimeout(t, 10*time.Second))
	var he *HandlerError
	if !errors.As(err, &he) || he.EventID != "e3" || he.Attempts != 2 {
		t.Fatalf("err = %v, want HandlerError for e3 after 2 attempts", err)
	}
	if cur, _, _ := store.Load(context.Background(), "bot"); cur != "c2" {
		t.Fatalf("checkpoint = %q, want c2 (before the failing event)", cur)
	}
	if h.ids() != "e1,e2" || h.calls["e4"] != 0 {
		t.Fatalf("handled = %s; e4 calls = %d", h.ids(), h.calls["e4"])
	}
	// A restart re-delivers the failed event first (at-least-once).
	h.fail["e3"] = false
	f2, err := c.NewFeedConsumer(FeedConfig{ConsumerID: "bot", Checkpoints: store, Handler: h.handle, BatchSize: 2})
	if err != nil {
		t.Fatal(err)
	}
	if err := f2.CatchUp(ctxTimeout(t, 10*time.Second)); err != nil {
		t.Fatal(err)
	}
	if h.ids() != "e1,e2,e3,e4,e5" {
		t.Fatalf("after restart handled = %s", h.ids())
	}
}

func TestFeedSkipsDuplicatesButAdvances(t *testing.T) {
	m := newMockAPI(t)
	newFeedServer(m, 3)
	c, _ := m.newTestClient(t, nil)
	h := newRecordingHandler()
	dedup := NewMemoryDedupStore(0)
	_ = dedup.Mark(context.Background(), "e2", time.Hour)
	f, store := newFeedConsumer(t, c, h, func(cfg *FeedConfig) { cfg.Dedup = dedup })
	if err := f.CatchUp(ctxTimeout(t, 10*time.Second)); err != nil {
		t.Fatal(err)
	}
	if h.ids() != "e1,e3" {
		t.Fatalf("handled = %s, want e1,e3", h.ids())
	}
	if cur, _, _ := store.Load(context.Background(), "bot"); cur != "c3" {
		t.Fatalf("checkpoint = %q", cur)
	}
	if ok, _ := dedup.Seen(context.Background(), "e3"); !ok {
		t.Fatal("handled events must be marked")
	}
}

func TestFeedCursorExpiredCallsTheResyncHook(t *testing.T) {
	m := newMockAPI(t)
	fs := newFeedServer(m, 3)
	fs.expired["c-ancient"] = true
	c, _ := m.newTestClient(t, nil)
	h := newRecordingHandler()
	var hookCalls int
	f, store := newFeedConsumer(t, c, h, func(cfg *FeedConfig) {
		cfg.StartAfter = "c-ancient"
		cfg.OnCursorExpired = func(ctx context.Context, expired *CursorExpiredError) (string, error) {
			hookCalls++
			if expired.Code != CodeCursorExpired {
				t.Errorf("code = %s", expired.Code)
			}
			return "c1", nil // resynced from REST; continue after c1
		}
	})
	if err := f.CatchUp(ctxTimeout(t, 10*time.Second)); err != nil {
		t.Fatal(err)
	}
	if hookCalls != 1 || h.ids() != "e2,e3" {
		t.Fatalf("hook=%d handled=%s", hookCalls, h.ids())
	}
	if cur, _, _ := store.Load(context.Background(), "bot"); cur != "c3" {
		t.Fatalf("checkpoint = %q", cur)
	}

	f2, _ := newFeedConsumer(t, c, newRecordingHandler(), func(cfg *FeedConfig) { cfg.StartAfter = "c-ancient" })
	err := f2.CatchUp(ctxTimeout(t, 10*time.Second))
	var expired *CursorExpiredError
	if !errors.As(err, &expired) {
		t.Fatalf("without a hook err = %v, want CursorExpiredError", err)
	}
}

func TestFeedGracefulShutdownFinishesTheInFlightHandlerAndCheckpointsIt(t *testing.T) {
	m := newMockAPI(t)
	newFeedServer(m, 4)
	c, _ := m.newTestClient(t, nil)
	h := newRecordingHandler()
	release := make(chan struct{})
	h.block["e2"] = release
	f, store := newFeedConsumer(t, c, h, func(cfg *FeedConfig) { cfg.ShutdownGrace = 5 * time.Second })
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- f.Run(ctx) }()
	for id := range h.started {
		if id == "e2" {
			break
		}
	}
	cancel() // stop while e2's handler is running
	time.Sleep(50 * time.Millisecond)
	close(release)
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Run = %v, want nil on graceful stop", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Run did not return")
	}
	if h.ids() != "e1,e2" {
		t.Fatalf("handled = %s; the in-flight handler must complete and nothing after it start", h.ids())
	}
	if cur, _, _ := store.Load(context.Background(), "bot"); cur != "c2" {
		t.Fatalf("checkpoint = %q, want c2", cur)
	}
}

func TestFeedPoisonHookSkipsTheEvent(t *testing.T) {
	m := newMockAPI(t)
	newFeedServer(m, 3)
	c, _ := m.newTestClient(t, nil)
	h := newRecordingHandler()
	h.fail["e2"] = true
	var dead []string
	f, store := newFeedConsumer(t, c, h, func(cfg *FeedConfig) {
		cfg.MaxHandlerAttempts = 3
		cfg.OnPoison = func(ctx context.Context, ev *Event, err error) error {
			dead = append(dead, ev.EventID)
			return nil
		}
	})
	if err := f.CatchUp(ctxTimeout(t, 10*time.Second)); err != nil {
		t.Fatal(err)
	}
	if strings.Join(dead, ",") != "e2" || h.calls["e2"] != 3 || h.ids() != "e1,e3" {
		t.Fatalf("dead=%v calls=%d handled=%s", dead, h.calls["e2"], h.ids())
	}
	if cur, _, _ := store.Load(context.Background(), "bot"); cur != "c3" {
		t.Fatalf("checkpoint = %q", cur)
	}
}

func TestFeedSurvivesTransientErrorsAndPollsForNewEvents(t *testing.T) {
	m := newMockAPI(t)
	fs := newFeedServer(m, 1)
	var mu sync.Mutex
	failures := 2
	m.handle("GET", opListEvents.Path, func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		fail := failures > 0
		if fail {
			failures--
		}
		mu.Unlock()
		if fail {
			writeJSON(w, 503, map[string]any{"code": "UNAVAILABLE", "error": "down"})
			return
		}
		fs.serve(w, r)
	})
	c, _ := m.newTestClient(t, func(cfg *Config) { cfg.Retry.MaxAttempts = 1 })
	h := newRecordingHandler()
	f, _ := newFeedConsumer(t, c, h, nil)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- f.Run(ctx) }()
	waitFor(t, func() bool { return h.ids() == "e1" })
	fs.append()
	waitFor(t, func() bool { return h.ids() == "e1,e2" })
	cancel()
	if err := <-done; err != nil {
		t.Fatalf("Run = %v", err)
	}
}

func TestFileStoresSurviveARestart(t *testing.T) {
	m := newMockAPI(t)
	fs := newFeedServer(m, 3)
	c, _ := m.newTestClient(t, nil)
	dir := t.TempDir()
	run := func() *recordingHandler {
		cp, err := NewFileCheckpointStore(filepath.Join(dir, "cp"))
		if err != nil {
			t.Fatal(err)
		}
		dd, err := OpenFileDedupStore(filepath.Join(dir, "dedup.log"))
		if err != nil {
			t.Fatal(err)
		}
		defer dd.Close()
		h := newRecordingHandler()
		f, err := c.NewFeedConsumer(FeedConfig{ConsumerID: "bot", Checkpoints: cp, Dedup: dd, Handler: h.handle})
		if err != nil {
			t.Fatal(err)
		}
		if err := f.CatchUp(ctxTimeout(t, 10*time.Second)); err != nil {
			t.Fatal(err)
		}
		return h
	}
	if got := run().ids(); got != "e1,e2,e3" {
		t.Fatalf("first run handled %s", got)
	}
	fs.append()
	if got := run().ids(); got != "e4" {
		t.Fatalf("second run handled %s, want only e4", got)
	}
}

func TestFileDedupStoreIsDurableExpiresAndToleratesATornLine(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "d", "dedup.log")
	s, err := OpenFileDedupStore(path)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	_ = s.Mark(ctx, "evt with space\nand newline", time.Hour)
	_ = s.Mark(ctx, "e-short", time.Minute)
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	// A crash mid-append leaves a torn last line.
	fh, _ := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0o600)
	_, _ = fh.WriteString("17000")
	_ = fh.Close()

	s2, err := OpenFileDedupStore(path)
	if err != nil {
		t.Fatalf("reopen with a torn line: %v", err)
	}
	defer s2.Close()
	if ok, _ := s2.Seen(ctx, "evt with space\nand newline"); !ok {
		t.Fatal("a marked id was lost across a restart")
	}
	s2.now = func() time.Time { return time.Now().Add(2 * time.Minute) }
	if ok, _ := s2.Seen(ctx, "e-short"); ok {
		t.Fatal("an expired id is still seen")
	}
	if ok, _ := s2.Seen(ctx, "never"); ok {
		t.Fatal("an unknown id is seen")
	}
	if info, err := os.Stat(path); err != nil || info.Mode().Perm() != 0o600 {
		t.Fatalf("dedup log mode = %v, %v", info.Mode().Perm(), err)
	}
}

func TestFileCheckpointStoreKeepsConsumersApart(t *testing.T) {
	s, err := NewFileCheckpointStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	if _, found, _ := s.Load(ctx, "a"); found {
		t.Fatal("found a checkpoint in an empty store")
	}
	_ = s.Save(ctx, "a", "c1")
	_ = s.Save(ctx, "b/../x", "c9")
	_ = s.Save(ctx, "a", "c2")
	if cur, found, err := s.Load(ctx, "a"); !found || cur != "c2" || err != nil {
		t.Fatalf("a = %q %v %v", cur, found, err)
	}
	if cur, _, _ := s.Load(ctx, "b/../x"); cur != "c9" {
		t.Fatalf("b = %q", cur)
	}
	entries, _ := os.ReadDir(s.dir)
	for _, e := range entries {
		if strings.HasPrefix(e.Name(), ".tmp-") {
			t.Fatalf("temporary file left behind: %s", e.Name())
		}
	}
}

func TestMemoryDedupStoreIsBounded(t *testing.T) {
	s := NewMemoryDedupStore(3)
	ctx := context.Background()
	for i := 1; i <= 5; i++ {
		_ = s.Mark(ctx, fmt.Sprintf("e%d", i), time.Hour)
	}
	if ok, _ := s.Seen(ctx, "e1"); ok {
		t.Fatal("the oldest id should have been evicted")
	}
	if ok, _ := s.Seen(ctx, "e5"); !ok {
		t.Fatal("the newest id was evicted")
	}
	if len(s.m) != 3 {
		t.Fatalf("size = %d", len(s.m))
	}
}

func waitFor(t *testing.T, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatal("condition not met in time")
}
