package evvapartner

import (
	"context"
	"errors"
	"net/http"
	"net/url"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/coder/websocket"
)

func TestRealtimeRefusedTokenWithoutACursorIsAGap(t *testing.T) {
	// A channel that never handled an event resumes by its sequence alone (no cursor to name): a refused token is a
	// gap the feed fills.
	m := newMockAPI(t)
	gaps := &gapRecorder{}
	second := make(chan map[string]any, 1)
	newRTServer(t, m, func(n int, c *rtConn) {
		switch n {
		case 1:
			if c.handshake("10101010-0000-4000-8000-000000000001", nil, nil) == nil {
				return
			}
			_ = c.ws.Close(websocket.StatusGoingAway, "")
		case 2:
			hello := c.handshake("10101010-0000-4000-8000-000000000002", map[string]any{"attempted": true, "ok": false, "reason": "unknown_token"}, nil)
			second <- hello
			_ = c.waitClosed(10 * time.Second)
		}
	})
	c, _ := m.newTestClient(t, nil)
	rc := newRealtime(t, c, func(context.Context, *Event) error { return nil }, func(cfg *RealtimeConfig) { cfg.OnGap = gaps.record })
	cancel, done := runInBackground(rc)
	var hello map[string]any
	select {
	case hello = <-second:
	case <-time.After(10 * time.Second):
		t.Fatal("no second connection")
	}
	waitFor(t, func() bool { return gaps.reasons() != "" })
	cancel()
	if err := waitDone(t, done); err != nil {
		t.Fatal(err)
	}
	cursors, _ := hello["resume"].(map[string]any)["cursors"].([]any)
	if len(cursors) != 1 {
		t.Fatalf("resume = %v", hello["resume"])
	}
	if _, has := cursors[0].(map[string]any)["cursor"]; has {
		t.Fatalf("a cursor was sent for a channel that handled nothing: %v", cursors)
	}
	if gaps.reasons() != "resume_refused" {
		t.Fatalf("gaps = %q", gaps.reasons())
	}
}

func TestRealtimeHelloOverTheConnectionLimitWaitsRetryAfterSecondsAndResumes(t *testing.T) {
	m := newMockAPI(t)
	handled := make(chan string, 4)
	var mu sync.Mutex
	var refusedAt, retriedAt time.Time
	newRTServer(t, m, func(n int, c *rtConn) {
		switch n {
		case 1:
			if c.handshake("30303030-0000-4000-8000-000000000001", nil, nil) == nil {
				return
			}
			c.event(testChannel, 1, envelope("e1", "c1"))
			c.expectAck(testChannel, 1)
			_ = c.ws.Close(websocket.StatusGoingAway, "SERVER_SHUTDOWN")
		case 2:
			hello := c.next("hello", 5*time.Second)
			if hello == nil {
				return
			}
			mu.Lock()
			refusedAt = time.Now()
			mu.Unlock()
			c.send("error", hello["frameId"].(string), nil, nil, map[string]any{
				"code": "SUBSCRIPTION_LIMIT_EXCEEDED", "detail": "connection limit reached", "retryAfterSeconds": 1,
			})
			_ = c.ws.Close(websocket.StatusGoingAway, "SERVER_SHUTDOWN")
		default:
			mu.Lock()
			retriedAt = time.Now()
			mu.Unlock()
			hello := c.handshake("30303030-0000-4000-8000-000000000003", map[string]any{"attempted": true, "ok": true, "channels": []string{testChannel}}, nil)
			if hello == nil {
				return
			}
			resume, _ := hello["resume"].(map[string]any)
			cursors, _ := resume["cursors"].([]any)
			if len(cursors) != 1 || cursors[0].(map[string]any)["seq"] != float64(1) {
				t.Errorf("resume after the refused hello = %v, want the same cursor (seq 1)", resume)
			}
			c.event(testChannel, 2, envelope("e2", "c2"))
			c.expectAck(testChannel, 2)
			_ = c.waitClosed(10 * time.Second)
		}
	})
	c, _ := m.newTestClient(t, nil)
	rc := newRealtime(t, c, func(_ context.Context, ev *Event) error { handled <- ev.EventID; return nil }, nil)
	cancel, done := runInBackground(rc)
	for want := 2; want > 0; want-- {
		select {
		case <-handled:
		case <-time.After(15 * time.Second):
			t.Fatal("never resumed after the refused hello")
		}
	}
	cancel()
	if err := waitDone(t, done); err != nil {
		t.Fatalf("Run = %v (SUBSCRIPTION_LIMIT_EXCEEDED is never terminal)", err)
	}
	mu.Lock()
	defer mu.Unlock()
	if wait := retriedAt.Sub(refusedAt); wait < 950*time.Millisecond {
		t.Fatalf("reconnected %s after the refused hello, want at least retryAfterSeconds (1 s)", wait)
	}
}

func TestRealtimeUpgrade503IsRetriedAfterRetryAfterAndIsNeverAnAuthRejection(t *testing.T) {
	m := newMockAPI(t)
	handled := make(chan string, 4)
	newRTServer(t, m, func(n int, c *rtConn) {
		if c.handshake("20202020-0000-4000-8000-000000000001", nil, nil) == nil {
			return
		}
		c.event(testChannel, 1, envelope("e1", "c1"))
		c.expectAck(testChannel, 1)
		_ = c.waitClosed(10 * time.Second)
	})
	accept := m.raw[realtimePath]
	var mu sync.Mutex
	var upgrades []time.Time
	m.handleRaw(realtimePath, func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		upgrades = append(upgrades, time.Now())
		n := len(upgrades)
		mu.Unlock()
		switch n {
		case 1:
			w.WriteHeader(http.StatusUnauthorized)
			return
		case 2:
			w.Header().Set("Retry-After", "1")
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		accept(w, r)
	})
	c, _ := m.newTestClient(t, nil)
	var states []RealtimeState
	var refusals atomic.Int64
	rc := newRealtime(t, c, func(_ context.Context, ev *Event) error { handled <- ev.EventID; return nil }, func(cfg *RealtimeConfig) {
		cfg.OnStateChange = func(s RealtimeState, err error) {
			mu.Lock()
			states = append(states, s)
			mu.Unlock()
			var refused *UpgradeRefusedError
			if errors.As(err, &refused) && (refused.StatusCode == http.StatusUnauthorized ||
				refused.StatusCode == http.StatusServiceUnavailable && refused.RetryAfter == time.Second) {
				refusals.Add(1)
			}
		}
	})
	cancel, done := runInBackground(rc)
	select {
	case <-handled:
	case <-time.After(15 * time.Second):
		t.Fatal("never connected after the 503s")
	}
	cancel()
	if err := waitDone(t, done); err != nil {
		t.Fatalf("Run = %v (a 503 at the upgrade is never terminal)", err)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(upgrades) != 3 {
		t.Fatalf("upgrades = %d", len(upgrades))
	}
	if gap := upgrades[2].Sub(upgrades[1]); gap < time.Second {
		t.Fatalf("reconnect after the 503 came %s later, before its Retry-After (1s)", gap)
	}
	if refusals.Load() != 2 {
		t.Fatalf("typed upgrade refusals reported = %d", refusals.Load())
	}
	// Neither refusal is an auth rejection: the one token was never thrown away.
	if m.calls() != 1 {
		t.Fatalf("token requests = %d, want 1", m.calls())
	}
	for _, s := range states[:len(states)-1] {
		if s == RealtimeStopped {
			t.Fatalf("states = %v", states)
		}
	}
}

func TestRealtimeCloseWithoutAReasonIsReadByItsCode(t *testing.T) {
	// 4401 with an EMPTY reason text and no error frame before it (as when the queued SESSION_REVOKED frame is lost):
	// a fresh token once; an abnormal close (no close frame at all) is an ordinary retry.
	m := newMockAPI(t)
	creds := make(chan string, 4)
	connected := make(chan struct{})
	newRTServer(t, m, func(n int, c *rtConn) {
		switch n {
		case 1:
			if c.handshake("30303030-0000-4000-8000-000000000001", nil, nil) == nil {
				return
			}
			_ = c.ws.CloseNow() // abnormal: no close frame
		case 2:
			hello := c.handshake("30303030-0000-4000-8000-000000000002", nil, nil)
			if hello == nil {
				return
			}
			creds <- hello["credential"].(string)
			_ = c.ws.Close(websocket.StatusCode(4401), "") // UNAUTHENTICATED, no text
		default:
			hello := c.handshake("30303030-0000-4000-8000-000000000003", nil, nil)
			if hello == nil {
				return
			}
			creds <- hello["credential"].(string)
			close(connected)
			_ = c.waitClosed(10 * time.Second)
		}
	})
	c, _ := m.newTestClient(t, nil)
	rc := newRealtime(t, c, func(context.Context, *Event) error { return nil }, nil)
	cancel, done := runInBackground(rc)
	select {
	case <-connected:
	case <-time.After(10 * time.Second):
		t.Fatal("no connection after the reasonless 4401")
	}
	cancel()
	if err := waitDone(t, done); err != nil {
		t.Fatal(err)
	}
	if before, after := <-creds, <-creds; before == after {
		t.Fatal("reconnected after a 4401 with the refused credential")
	}
	if m.calls() != 2 {
		t.Fatalf("token requests = %d, want 2 (one fresh token after the 4401, none after the abnormal close)", m.calls())
	}
}

// closingTransport stands in for a WebTransport session the edge closes with session error code 3 and no frame.
type closingTransport struct{ dials atomic.Int64 }

func (t *closingTransport) Name() string { return "webtransport" }

func (t *closingTransport) Dial(context.Context, *url.URL, http.Header) (RealtimeConn, error) {
	t.dials.Add(1)
	return &closingConn{}, nil
}

type closingConn struct{}

func (c *closingConn) ReadFrame(context.Context) ([]byte, error) {
	return nil, &RealtimeCloseError{Transport: "webtransport", Code: 3, Reason: WebTransportCloseReason(3)}
}
func (c *closingConn) WriteFrame(context.Context, []byte) error { return nil }
func (c *closingConn) Close() error                             { return nil }

func TestRealtimeWebTransportCode3WithoutAFrameGetsOneFreshTokenThenStops(t *testing.T) {
	if WebTransportCloseReason(3) != CloseUnauthenticated || WebSocketCloseReason(4401) != CloseUnauthenticated {
		t.Fatal("close code vocabulary")
	}
	m := newMockAPI(t)
	c, _ := m.newTestClient(t, nil)
	tr := &closingTransport{}
	rc := newRealtime(t, c, func(context.Context, *Event) error { return nil }, func(cfg *RealtimeConfig) {
		cfg.Transport = tr
		cfg.HandshakeTimeout = 2 * time.Second
	})
	_, done := runInBackground(rc)
	err := waitDone(t, done)
	var closed *RealtimeCloseError
	if !errors.As(err, &closed) || closed.Reason != CloseUnauthenticated || closed.Message != "" {
		t.Fatalf("Run = %v, want the reasonless UNAUTHENTICATED close", err)
	}
	if tr.dials.Load() != 2 || m.calls() != 2 {
		t.Fatalf("dials = %d, token requests = %d; want exactly one retry with a fresh token", tr.dials.Load(), m.calls())
	}
}

func TestRealtimeMalformedResumeRestartsEvenACursorResumedChannel(t *testing.T) {
	// A `malformed` resume was not parsed: the server stashed no feed cursor, so the channel starts from now — a gap
	// for the feed to fill, and the old mark must not drop the new stream's frames.
	m := newMockAPI(t)
	gaps := &gapRecorder{}
	handled := make(chan string, 4)
	newRTServer(t, m, func(n int, c *rtConn) {
		switch n {
		case 1:
			if c.handshake("40404040-0000-4000-8000-000000000001", nil, nil) == nil {
				return
			}
			c.event(testChannel, 1, envelope("e1", "c1"))
			c.expectAck(testChannel, 1)
			c.event(testChannel, 2, envelope("e2", "c2"))
			c.expectAck(testChannel, 2)
			_ = c.ws.Close(websocket.StatusGoingAway, "")
		case 2:
			if c.handshake("40404040-0000-4000-8000-000000000002", map[string]any{"attempted": true, "ok": false, "reason": "malformed"}, nil) == nil {
				return
			}
			c.event(testChannel, 1, envelope("e3", "c3")) // a fresh stream: seq 1 again
			c.expectAck(testChannel, 1)
			_ = c.waitClosed(10 * time.Second)
		}
	})
	c, _ := m.newTestClient(t, nil)
	rc := newRealtime(t, c, func(_ context.Context, ev *Event) error { handled <- ev.EventID; return nil },
		func(cfg *RealtimeConfig) { cfg.OnGap = gaps.record })
	cancel, done := runInBackground(rc)
	for i := 0; i < 3; i++ {
		select {
		case <-handled:
		case <-time.After(10 * time.Second):
			t.Fatalf("handled only %d events", i)
		}
	}
	cancel()
	if err := waitDone(t, done); err != nil {
		t.Fatal(err)
	}
	if gaps.reasons() != "resume_refused" {
		t.Fatalf("gaps = %q", gaps.reasons())
	}
}
