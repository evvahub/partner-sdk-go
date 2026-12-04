package evvapartner

import (
	"context"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/coder/websocket"
)

// TestEventStreamFillsRealtimeGapsFromTheFeedInOrderAndOnce drives the whole fallback path:
//
//  1. the feed already holds e1..e3: the initial catch-up handles them before any realtime event;
//  2. e4 is published to the feed and over realtime: handled once (whichever path wins, the other is a duplicate);
//  3. e5 and e6 are published to the feed, but realtime delivers only e6 (seq skips one): the gap triggers a
//     catch-up that handles e5 BEFORE e6, and realtime's copy of e6 is a duplicate;
//  4. the durable checkpoint ends at e6's cursor.
func TestEventStreamFillsRealtimeGapsFromTheFeedInOrderAndOnce(t *testing.T) {
	m := newMockAPI(t)
	fs := newFeedServer(m, 3)
	step := make(chan int, 4)
	newRTServer(t, m, func(n int, c *rtConn) {
		if n != 1 {
			_ = c.waitClosed(10 * time.Second)
			return
		}
		if c.handshake("99999999-0000-4000-8000-000000000001", nil, nil) == nil {
			return
		}
		<-step // initial catch-up done
		fs.append()
		c.event(testChannel, 1, envelope("e4", "c4"))
		c.expectAck(testChannel, 1)
		<-step // e4 handled
		fs.append()
		fs.append()
		c.event(testChannel, 3, envelope("e6", "c6")) // seq 2 (e5) never sent over realtime
		c.expectAck(testChannel, 3)
		_ = c.waitClosed(10 * time.Second)
	})
	c, _ := m.newTestClient(t, nil)
	var mu sync.Mutex
	var order []string
	sources := map[string]EventSource{}
	h := func(ctx context.Context, ev *Event) error {
		mu.Lock()
		defer mu.Unlock()
		order = append(order, ev.EventID)
		sources[ev.EventID] = ev.Source
		return nil
	}
	handled := func() string {
		mu.Lock()
		defer mu.Unlock()
		return strings.Join(order, ",")
	}
	store := NewMemoryCheckpointStore()
	stream, err := c.NewEventStream(EventStreamConfig{
		ConsumerID: "bot", Checkpoints: store, Handler: h, BatchSize: 2,
		Realtime: RealtimeConfig{ApplicationID: testAppID, ReconnectBaseDelay: 5 * time.Millisecond},
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- stream.Run(ctx) }()

	waitFor(t, func() bool { return handled() == "e1,e2,e3" })
	step <- 1
	waitFor(t, func() bool { return handled() == "e1,e2,e3,e4" })
	step <- 2
	waitFor(t, func() bool { return handled() == "e1,e2,e3,e4,e5,e6" })
	waitFor(t, func() bool { return stream.Cursor() == "c6" })
	time.Sleep(100 * time.Millisecond) // nothing more may be handled
	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Run = %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("Run did not return")
	}
	if got := handled(); got != "e1,e2,e3,e4,e5,e6" {
		t.Fatalf("handled %s", got)
	}
	if sources["e1"] != SourceFeed || sources["e5"] != SourceFeed {
		t.Fatalf("sources = %v", sources)
	}
	if cur, _, _ := store.Load(context.Background(), "bot"); cur != "c6" {
		t.Fatalf("checkpoint = %q", cur)
	}
}

func TestEventStreamFallsBackToPollingWhenRealtimeIsDenied(t *testing.T) {
	m := newMockAPI(t)
	fs := newFeedServer(m, 1)
	newRTServer(t, m, func(n int, c *rtConn) {
		c.handshake("98989898-0000-4000-8000-000000000001", nil, []string{testChannel})
		_ = c.ws.Close(websocket.StatusNormalClosure, "")
	})
	c, _ := m.newTestClient(t, nil)
	h := newRecordingHandler()
	stream, err := c.NewEventStream(EventStreamConfig{
		ConsumerID: "bot", Checkpoints: NewMemoryCheckpointStore(), Handler: h.handle,
		PollInterval: 20 * time.Millisecond, ReconcileInterval: time.Hour,
		Realtime: RealtimeConfig{ApplicationID: testAppID},
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- stream.Run(ctx) }()
	waitFor(t, func() bool { return h.ids() == "e1" })
	waitFor(t, func() bool { return stream.RealtimeErr() != nil })
	fs.append()
	waitFor(t, func() bool { return h.ids() == "e1,e2" }) // picked up by polling, not by the hourly reconcile
	cancel()
	if err := <-done; err != nil {
		t.Fatalf("Run = %v", err)
	}
}

func TestEventStreamRejectsHandlersOnTheRealtimeConfig(t *testing.T) {
	m := newMockAPI(t)
	c, _ := m.newTestClient(t, nil)
	h := func(context.Context, *Event) error { return nil }
	if _, err := c.NewEventStream(EventStreamConfig{ConsumerID: "x", Checkpoints: NewMemoryCheckpointStore(), Handler: h,
		Realtime: RealtimeConfig{Handler: h}}); err == nil {
		t.Fatal("a realtime handler on the stream config was accepted")
	}
	if _, err := c.NewEventStream(EventStreamConfig{ConsumerID: "x", Handler: h}); err == nil {
		t.Fatal("a stream without a checkpoint store was accepted")
	}
}

func TestCatchUpGateReopensOnlyWhenNoNewRequestArrived(t *testing.T) {
	g := newCatchUpGate()
	ctx := ctxTimeout(t, time.Second)
	if err := g.wait(ctx); err != nil {
		t.Fatal("a new gate must be open")
	}
	g.request()
	gen := g.begin()
	g.request() // another gap during the catch-up
	if g.finish(gen) {
		t.Fatal("the gate reopened although a catch-up was requested meanwhile")
	}
	short, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	if err := g.wait(short); err == nil {
		t.Fatal("the gate should still be closed")
	}
	if !g.finish(g.begin()) {
		t.Fatal("the gate should reopen")
	}
	if err := g.wait(ctx); err != nil {
		t.Fatal("the gate should be open")
	}
}

func TestGraceContextOutlivesCancellationForTheGracePeriodOnly(t *testing.T) {
	parent, cancel := context.WithCancel(context.Background())
	hctx, stop := graceContext(parent, 50*time.Millisecond)
	defer stop()
	cancel()
	select {
	case <-hctx.Done():
		t.Fatal("the handler context was canceled with its parent")
	case <-time.After(20 * time.Millisecond):
	}
	select {
	case <-hctx.Done():
	case <-time.After(time.Second):
		t.Fatal("the handler context outlived the grace period")
	}
}
