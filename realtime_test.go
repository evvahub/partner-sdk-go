package evvapartner

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/coder/websocket"
)

// ── A MOCK REALTIME SERVER SPEAKING THE FRAME PROTOCOL ────────────────────────────────────────────────────────────

type rtServer struct {
	t      *testing.T
	m      *mockAPI
	mu     sync.Mutex
	conns  int
	script func(n int, c *rtConn)
}

type rtConn struct {
	t      *testing.T
	ws     *websocket.Conn
	frames chan map[string]any
	closed chan error
	n      int
}

// newRTServer mounts /realtime on m. script runs once per accepted connection (n counts from 1). Every upgrade is
// checked for the S2S rules: no query string, no Origin, no Cookie.
func newRTServer(t *testing.T, m *mockAPI, script func(n int, c *rtConn)) *rtServer {
	s := &rtServer{t: t, m: m, script: script}
	m.handleRaw(realtimePath, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.RawQuery != "" || r.Header.Get("Origin") != "" || r.Header.Get("Cookie") != "" || r.Header.Get("Authorization") != "" {
			t.Errorf("realtime upgrade carried query=%q origin=%q cookie=%q authorization=%q",
				r.URL.RawQuery, r.Header.Get("Origin"), r.Header.Get("Cookie"), r.Header.Get("Authorization"))
		}
		if !strings.HasPrefix(r.Header.Get("User-Agent"), "evva-partner-sdk-go/") {
			t.Errorf("realtime upgrade User-Agent = %q", r.Header.Get("User-Agent"))
		}
		ws, err := websocket.Accept(w, r, nil)
		if err != nil {
			t.Errorf("accept: %v", err)
			return
		}
		defer ws.CloseNow()
		s.mu.Lock()
		s.conns++
		n := s.conns
		s.mu.Unlock()
		c := &rtConn{t: t, ws: ws, frames: make(chan map[string]any, 64), closed: make(chan error, 1)}
		go c.readLoop()
		script(n, c)
	})
	return s
}

func (s *rtServer) count() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.conns
}

func (c *rtConn) readLoop() {
	for {
		_, b, err := c.ws.Read(context.Background())
		if err != nil {
			c.closed <- err
			close(c.frames)
			return
		}
		var f map[string]any
		if err := json.Unmarshal(b, &f); err != nil {
			c.t.Errorf("client sent invalid JSON: %s", b)
			continue
		}
		c.checkClientFrame(f)
		c.frames <- f
	}
}

// checkClientFrame asserts the envelope the server's parseClientFrame requires.
func (c *rtConn) checkClientFrame(f map[string]any) {
	for _, k := range []string{"protocolVersion", "type", "frameId", "sentAt", "channel", "seq", "correlationId", "payload"} {
		if _, ok := f[k]; !ok {
			c.t.Errorf("client frame lacks %q: %v", k, f)
		}
	}
	if f["protocolVersion"] != float64(1) {
		c.t.Errorf("protocolVersion = %v", f["protocolVersion"])
	}
	if id, _ := f["frameId"].(string); !framePattern.MatchString(id) {
		c.t.Errorf("frameId %q", id)
	}
	if at, _ := f["sentAt"].(string); !canonicalInstantPattern.MatchString(at) {
		c.t.Errorf("sentAt %q is not canonical", at)
	}
	switch f["type"] {
	case "hello", "subscribe", "unsubscribe", "ping", "ack":
	default:
		c.t.Errorf("client sent a server-only frame type %v", f["type"])
	}
}

// next returns the next client frame of the given type (others fail the test), or nil after timeout/close.
func (c *rtConn) next(typ string, timeout time.Duration) map[string]any {
	select {
	case f, ok := <-c.frames:
		if !ok {
			c.t.Errorf("connection %d closed while waiting for %s", c.n, typ)
			return nil
		}
		if f["type"] != typ {
			c.t.Errorf("got %v frame, want %s: %v", f["type"], typ, f)
			return nil
		}
		return f
	case <-time.After(timeout):
		c.t.Errorf("no %s frame within %v", typ, timeout)
		return nil
	}
}

// quiet reports whether no client frame arrives within d.
func (c *rtConn) quiet(d time.Duration) (map[string]any, bool) {
	select {
	case f, ok := <-c.frames:
		if !ok {
			return nil, true
		}
		return f, false
	case <-time.After(d):
		return nil, true
	}
}

var srvFrameN struct {
	sync.Mutex
	n int
}

func (c *rtConn) send(typ, frameID string, channel *string, seq *int64, payload any) {
	if frameID == "" {
		srvFrameN.Lock()
		srvFrameN.n++
		frameID = fmt.Sprintf("s-%d", srvFrameN.n)
		srvFrameN.Unlock()
	}
	b, _ := json.Marshal(map[string]any{
		"protocolVersion": 1, "type": typ, "frameId": frameID, "sentAt": canonicalInstant(time.Now()),
		"channel": channel, "seq": seq, "correlationId": nil, "payload": payload,
		"futureField": "ignored by clients", // additive tolerance
	})
	if err := c.ws.Write(context.Background(), websocket.MessageText, b); err != nil {
		c.t.Logf("server write: %v", err)
	}
}

// handshake answers hello and subscribe; it returns the hello payload.
func (c *rtConn) handshake(connRef string, resume any, denied []string) map[string]any {
	hello := c.next("hello", 5*time.Second)
	if hello == nil {
		return nil
	}
	if resume == nil {
		resume = map[string]any{"attempted": false, "ok": false}
	}
	c.send("welcome", hello["frameId"].(string), nil, nil, map[string]any{
		"connectionRef": connRef, "protocolVersion": 1, "transport": "websocket", "resume": resume,
	})
	sub := c.next("subscribe", 5*time.Second)
	if sub == nil {
		return nil
	}
	channels, _ := sub["payload"].(map[string]any)["channels"].([]any)
	var granted []string
	for _, ch := range channels {
		granted = append(granted, ch.(string))
	}
	if denied != nil {
		granted = nil
	}
	if denied == nil {
		denied = []string{}
	}
	c.send("subscribed", sub["frameId"].(string), nil, nil, map[string]any{"granted": granted, "denied": denied})
	return hello["payload"].(map[string]any)
}

func (c *rtConn) event(channel string, seq int64, ev map[string]any) {
	ch, s := channel, seq
	c.send("event", "", &ch, &s, ev)
}

func (c *rtConn) expectAck(channel string, seq int64) {
	f := c.next("ack", 5*time.Second)
	if f == nil {
		return
	}
	if f["channel"] != channel || f["seq"] != float64(seq) {
		c.t.Errorf("ack = channel %v seq %v, want %s %d", f["channel"], f["seq"], channel, seq)
	}
}

func (c *rtConn) waitClosed(timeout time.Duration) error {
	for {
		select {
		case _, ok := <-c.frames:
			if !ok {
				return <-c.closed
			}
		case <-time.After(timeout):
			return errors.New("not closed")
		}
	}
}

func envelope(id, cursor string) map[string]any {
	return map[string]any{
		"eventId": id, "type": EventMessageReceived, "schemaVersion": 1,
		"occurredAt": "2026-12-01T10:00:00.000Z", "publishedAt": "2026-12-01T10:00:00.050Z",
		"applicationId": testAppID, "agencyId": "ag1", "creatorId": "cr1", "conversationId": "cv1",
		"cursor": cursor, "data": map[string]any{"messageId": "m-" + id, "conversationId": "cv1"},
	}
}

var testChannel = ApplicationChannel(testAppID)

type gapRecorder struct {
	mu   sync.Mutex
	gaps []Gap
}

func (g *gapRecorder) record(_ context.Context, gap Gap) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.gaps = append(g.gaps, gap)
}

func (g *gapRecorder) reasons() string {
	g.mu.Lock()
	defer g.mu.Unlock()
	var out []string
	for _, gap := range g.gaps {
		out = append(out, string(gap.Reason))
	}
	return strings.Join(out, ",")
}

func newRealtime(t *testing.T, c *Client, h EventHandler, mutate func(*RealtimeConfig)) *RealtimeClient {
	t.Helper()
	cfg := RealtimeConfig{
		Handler: h, ApplicationID: testAppID,
		ReconnectBaseDelay: 5 * time.Millisecond, ReconnectMaxDelay: 20 * time.Millisecond,
		HandshakeTimeout: 5 * time.Second, MaxHandlerAttempts: 1,
	}
	if mutate != nil {
		mutate(&cfg)
	}
	rc, err := c.NewRealtimeClient(cfg)
	if err != nil {
		t.Fatal(err)
	}
	return rc
}

func runInBackground(rc *RealtimeClient) (context.CancelFunc, chan error) {
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- rc.Run(ctx) }()
	return cancel, done
}

func waitDone(t *testing.T, done chan error) error {
	t.Helper()
	select {
	case err := <-done:
		return err
	case <-time.After(10 * time.Second):
		t.Fatal("Run did not return")
		return nil
	}
}

// ── TESTS ─────────────────────────────────────────────────────────────────────────────────────────────────────────

func TestRealtimeHandshakeDeliversAndAcksOnlyAfterTheHandler(t *testing.T) {
	m := newMockAPI(t)
	meRoute(m) // the application id is resolved through App.Me
	handlerStarted := make(chan string, 4)
	release := make(chan struct{})
	scriptDone := make(chan struct{})
	var clientClose error
	newRTServer(t, m, func(n int, c *rtConn) {
		defer close(scriptDone)
		hello := c.handshake("11111111-0000-4000-8000-000000000001", nil, nil)
		if hello == nil {
			return
		}
		if cred, _ := hello["credential"].(string); !strings.HasPrefix(cred, "evpa_test_") {
			t.Errorf("hello credential = %q", cred)
		}
		if hello["principal"] != "application" {
			t.Errorf("hello principal = %v", hello["principal"])
		}
		if _, has := hello["resume"]; has {
			t.Errorf("a first connection must not ask to resume: %v", hello)
		}
		c.event(testChannel, 1, envelope("e1", "c1"))
		<-handlerStarted
		if f, quiet := c.quiet(200 * time.Millisecond); !quiet {
			t.Errorf("client sent %v before its handler returned", f)
		}
		close(release)
		c.expectAck(testChannel, 1)
		clientClose = c.waitClosed(10 * time.Second)
	})
	c, _ := m.newTestClient(t, nil)
	var handled []string
	var mu sync.Mutex
	rc := newRealtime(t, c, func(ctx context.Context, ev *Event) error {
		handlerStarted <- ev.EventID
		<-release
		mu.Lock()
		handled = append(handled, fmt.Sprintf("%s/%s/%s/%d", ev.EventID, ev.Source, ev.Channel, ev.Seq))
		mu.Unlock()
		return nil
	}, func(cfg *RealtimeConfig) { cfg.ApplicationID = "" })
	var states []RealtimeState
	rc.cfg.OnStateChange = func(s RealtimeState, err error) {
		mu.Lock()
		states = append(states, s)
		mu.Unlock()
	}
	cancel, done := runInBackground(rc)
	waitFor(t, func() bool { mu.Lock(); defer mu.Unlock(); return len(handled) == 1 })
	time.Sleep(100 * time.Millisecond) // let the ack go out
	cancel()
	if err := waitDone(t, done); err != nil {
		t.Fatalf("Run = %v", err)
	}
	<-scriptDone
	if websocket.CloseStatus(clientClose) != websocket.StatusNormalClosure {
		t.Errorf("client closed with %v, want a normal 1000 close", clientClose)
	}
	if handled[0] != "e1/realtime/"+testChannel+"/1" { // the channel and its seq are exposed to the handler
		t.Errorf("handled = %v", handled)
	}
	if fmt.Sprint(states) != "[connecting connected stopped]" {
		t.Errorf("states = %v", states)
	}
}

func TestRealtimeReconnectsAndResumesWithTokenAndCursors(t *testing.T) {
	m := newMockAPI(t)
	handled := make(chan string, 10)
	gaps := &gapRecorder{}
	newRTServer(t, m, func(n int, c *rtConn) {
		switch n {
		case 1:
			if c.handshake("aaaaaaaa-0000-4000-8000-000000000001", nil, nil) == nil {
				return
			}
			c.event(testChannel, 1, envelope("e1", "c1"))
			c.expectAck(testChannel, 1)
			c.event(testChannel, 2, envelope("e2", "c2"))
			c.expectAck(testChannel, 2)
			_ = c.ws.Close(websocket.StatusGoingAway, "deploy") // SERVER_SHUTDOWN: retryable
		case 2:
			hello := c.handshake("bbbbbbbb-0000-4000-8000-000000000002", map[string]any{"attempted": true, "ok": true, "channels": []string{testChannel}}, nil)
			if hello == nil {
				return
			}
			resume, _ := hello["resume"].(map[string]any)
			cursors, _ := resume["cursors"].([]any)
			if resume["token"] != "aaaaaaaa-0000-4000-8000-000000000001" || resume["supersede"] != true || len(cursors) != 1 {
				t.Errorf("resume = %v", resume)
				return
			}
			if cur := cursors[0].(map[string]any); cur["channel"] != testChannel || cur["seq"] != float64(2) {
				t.Errorf("cursor = %v, want seq 2", cur)
			}
			c.event(testChannel, 3, envelope("e3", "c3"))
			c.expectAck(testChannel, 3)
			_ = c.waitClosed(10 * time.Second)
		}
	})
	c, _ := m.newTestClient(t, nil)
	rc := newRealtime(t, c, func(ctx context.Context, ev *Event) error { handled <- ev.EventID; return nil },
		func(cfg *RealtimeConfig) { cfg.OnGap = gaps.record })
	cancel, done := runInBackground(rc)
	var got []string
	for len(got) < 3 {
		select {
		case id := <-handled:
			got = append(got, id)
		case <-time.After(10 * time.Second):
			t.Fatalf("handled only %v", got)
		}
	}
	cancel()
	if err := waitDone(t, done); err != nil {
		t.Fatal(err)
	}
	if strings.Join(got, ",") != "e1,e2,e3" || gaps.reasons() != "" {
		t.Fatalf("handled %v, gaps %q", got, gaps.reasons())
	}
}

func TestRealtimeReportsRejectedAndRefusedResumesAsGaps(t *testing.T) {
	m := newMockAPI(t)
	handled := make(chan string, 10)
	gaps := &gapRecorder{}
	newRTServer(t, m, func(n int, c *rtConn) {
		switch n {
		case 1:
			if c.handshake("cccccccc-0000-4000-8000-000000000001", nil, nil) == nil {
				return
			}
			c.event(testChannel, 1, envelope("e1", "c1"))
			c.expectAck(testChannel, 1)
			c.event(testChannel, 2, envelope("e2", "c2"))
			c.expectAck(testChannel, 2)
			_ = c.ws.Close(websocket.StatusCode(4500), "INTERNAL_ERROR")
		case 2:
			if c.handshake("cccccccc-0000-4000-8000-000000000002", map[string]any{"attempted": true, "ok": true, "channels": []string{testChannel}}, nil) == nil {
				return
			}
			ch := testChannel
			c.send("error", "", &ch, nil, map[string]any{"code": "RESUME_REJECTED", "detail": "channel '" + ch + "' resume gap: refetch from the owning context"})
			// The stream restarted on the server; seq 1 must not be dropped as a duplicate of the old mark (2).
			c.event(testChannel, 1, envelope("e3", "c3"))
			c.expectAck(testChannel, 1)
			_ = c.ws.Close(websocket.StatusCode(4429), "CONNECTION_TOO_SLOW")
		case 3:
			// Item 21: the application channel resumes by its FEED cursor, whatever the token's fate — the server never
			// remembers a sourced channel, so the token is unknown, yet it replays from c3 and numbers on from 2.
			hello := c.handshake("cccccccc-0000-4000-8000-000000000003", map[string]any{"attempted": true, "ok": false, "reason": "unknown_token"}, nil)
			if hello == nil {
				return
			}
			cursors, _ := hello["resume"].(map[string]any)["cursors"].([]any)
			if len(cursors) != 1 || cursors[0].(map[string]any)["cursor"] != "c3" || cursors[0].(map[string]any)["seq"] != float64(1) {
				t.Errorf("resume cursors = %v, want the feed cursor c3 at seq 1", cursors)
			}
			c.event(testChannel, 2, envelope("e4", "c4"))
			c.expectAck(testChannel, 2)
			_ = c.waitClosed(10 * time.Second)
		}
	})
	c, _ := m.newTestClient(t, nil)
	rc := newRealtime(t, c, func(ctx context.Context, ev *Event) error { handled <- ev.EventID; return nil },
		func(cfg *RealtimeConfig) { cfg.OnGap = gaps.record })
	cancel, done := runInBackground(rc)
	var got []string
	for len(got) < 4 {
		select {
		case id := <-handled:
			got = append(got, id)
		case <-time.After(10 * time.Second):
			t.Fatalf("handled only %v", got)
		}
	}
	cancel()
	if err := waitDone(t, done); err != nil {
		t.Fatal(err)
	}
	if strings.Join(got, ",") != "e1,e2,e3,e4" {
		t.Fatalf("handled %v", got)
	}
	// The refused TOKEN is no gap for a channel resumed by its feed cursor: no feed catch-up is needed (item 21).
	if gaps.reasons() != "resume_rejected" {
		t.Fatalf("gaps = %q", gaps.reasons())
	}
}

func TestRealtimeDropsRedeliveriesAndReportsSequenceGapsAndRestarts(t *testing.T) {
	m := newMockAPI(t)
	handled := make(chan string, 10)
	gaps := &gapRecorder{}
	newRTServer(t, m, func(n int, c *rtConn) {
		if c.handshake("dddddddd-0000-4000-8000-000000000001", nil, nil) == nil {
			return
		}
		c.event(testChannel, 1, envelope("e1", "c1"))
		c.expectAck(testChannel, 1)
		c.event(testChannel, 2, envelope("e2", "c2"))
		c.expectAck(testChannel, 2)
		c.event(testChannel, 2, envelope("e2", "c2")) // redelivery: neither handled nor acked again
		c.event(testChannel, 4, envelope("e4", "c4")) // seq 3 skipped
		c.expectAck(testChannel, 4)
		// A second SEQ_FIRST means the stream started over.
		c.event(testChannel, 1, envelope("e9", "c9"))
		c.expectAck(testChannel, 1)
		_ = c.waitClosed(10 * time.Second)
	})
	c, _ := m.newTestClient(t, nil)
	rc := newRealtime(t, c, func(ctx context.Context, ev *Event) error { handled <- ev.EventID; return nil },
		func(cfg *RealtimeConfig) { cfg.OnGap = gaps.record })
	cancel, done := runInBackground(rc)
	var got []string
	for len(got) < 4 {
		select {
		case id := <-handled:
			got = append(got, id)
		case <-time.After(10 * time.Second):
			t.Fatalf("handled only %v", got)
		}
	}
	time.Sleep(100 * time.Millisecond)
	cancel()
	if err := waitDone(t, done); err != nil {
		t.Fatal(err)
	}
	if strings.Join(got, ",") != "e1,e2,e4,e9" || len(handled) != 0 {
		t.Fatalf("handled %v (+%d)", got, len(handled))
	}
	if gaps.reasons() != "sequence_gap,stream_restart" {
		t.Fatalf("gaps = %q", gaps.reasons())
	}
}

func TestRealtimeHandlerFailureIsReportedAndAcknowledged(t *testing.T) {
	m := newMockAPI(t)
	gaps := &gapRecorder{}
	acked := make(chan struct{})
	newRTServer(t, m, func(n int, c *rtConn) {
		if c.handshake("eeeeeeee-0000-4000-8000-000000000001", nil, nil) == nil {
			return
		}
		c.event(testChannel, 1, envelope("e1", "c1"))
		c.expectAck(testChannel, 1)
		close(acked)
		_ = c.waitClosed(10 * time.Second)
	})
	c, _ := m.newTestClient(t, nil)
	calls := 0
	rc := newRealtime(t, c, func(ctx context.Context, ev *Event) error { calls++; return errors.New("downstream unavailable") },
		func(cfg *RealtimeConfig) { cfg.OnGap = gaps.record; cfg.MaxHandlerAttempts = 2 })
	cancel, done := runInBackground(rc)
	select {
	case <-acked:
	case <-time.After(10 * time.Second):
		t.Fatal("no ack")
	}
	cancel()
	if err := waitDone(t, done); err != nil {
		t.Fatal(err)
	}
	if calls != 2 || gaps.reasons() != "handler_failed" || gaps.gaps[0].EventID != "e1" {
		t.Fatalf("calls=%d gaps=%v", calls, gaps.gaps)
	}
}

func TestRealtimeHeartbeatDetectsADeadConnection(t *testing.T) {
	m := newMockAPI(t)
	second := make(chan struct{})
	newRTServer(t, m, func(n int, c *rtConn) {
		switch n {
		case 1:
			if c.handshake("ffffffff-0000-4000-8000-000000000001", nil, nil) == nil {
				return
			}
			ping := c.next("ping", 5*time.Second)
			if ping == nil {
				return
			}
			c.send("pong", ping["frameId"].(string), nil, nil, map[string]any{})
			// The next ping goes unanswered: the client must give up on this connection by itself.
			if c.next("ping", 5*time.Second) == nil {
				return
			}
			if err := c.waitClosed(5 * time.Second); err != nil && err.Error() == "not closed" {
				t.Errorf("client kept a dead connection open")
			}
		case 2:
			if c.handshake("ffffffff-0000-4000-8000-000000000002", map[string]any{"attempted": true, "ok": true, "channels": []string{testChannel}}, nil) == nil {
				return
			}
			close(second)
			_ = c.waitClosed(10 * time.Second)
		}
	})
	c, _ := m.newTestClient(t, nil)
	rc := newRealtime(t, c, func(ctx context.Context, ev *Event) error { return nil },
		func(cfg *RealtimeConfig) {
			cfg.HeartbeatInterval = 50 * time.Millisecond
			cfg.HeartbeatTimeout = 150 * time.Millisecond
		})
	cancel, done := runInBackground(rc)
	select {
	case <-second:
	case <-time.After(10 * time.Second):
		t.Fatal("the client did not reconnect after a heartbeat timeout")
	}
	cancel()
	if err := waitDone(t, done); err != nil {
		t.Fatal(err)
	}
}

func TestRealtimeUnauthenticatedReconnectsWithANewToken(t *testing.T) {
	m := newMockAPI(t)
	creds := make(chan string, 4)
	connected := make(chan struct{})
	newRTServer(t, m, func(n int, c *rtConn) {
		if n == 1 {
			hello := c.next("hello", 5*time.Second)
			if hello == nil {
				return
			}
			creds <- hello["payload"].(map[string]any)["credential"].(string)
			c.send("error", hello["frameId"].(string), nil, nil, map[string]any{"code": "UNAUTHENTICATED", "detail": "credential did not authenticate"})
			_ = c.ws.Close(websocket.StatusCode(4401), "UNAUTHENTICATED")
			return
		}
		hello := c.handshake("abababab-0000-4000-8000-000000000002", nil, nil)
		if hello == nil {
			return
		}
		creds <- hello["credential"].(string)
		close(connected)
		_ = c.waitClosed(10 * time.Second)
	})
	c, _ := m.newTestClient(t, nil)
	rc := newRealtime(t, c, func(ctx context.Context, ev *Event) error { return nil }, nil)
	cancel, done := runInBackground(rc)
	select {
	case <-connected:
	case <-time.After(10 * time.Second):
		t.Fatal("no second connection")
	}
	cancel()
	if err := waitDone(t, done); err != nil {
		t.Fatal(err)
	}
	first, second := <-creds, <-creds
	if first == second {
		t.Fatalf("reconnected with the refused credential %s", RedactToken(first))
	}
	if m.calls() != 2 {
		t.Fatalf("token requests = %d, want 2", m.calls())
	}
}

func TestRealtimeStopsOnNonRetryableOutcomes(t *testing.T) {
	cases := map[string]struct {
		script func(c *rtConn)
		check  func(err error) bool
	}{
		"unsupported protocol version": {
			script: func(c *rtConn) {
				hello := c.next("hello", 5*time.Second)
				c.send("error", hello["frameId"].(string), nil, nil, map[string]any{"code": "UNSUPPORTED_PROTOCOL_VERSION", "detail": "no", "supportedVersions": []int{2}})
				_ = c.ws.Close(websocket.StatusCode(4406), "PROTOCOL_VERSION_UNSUPPORTED")
			},
			check: func(err error) bool {
				var re *RealtimeError
				return errors.As(err, &re) && re.Code == RealtimeErrUnsupportedProtocolVersion
			},
		},
		"subscription denied": {
			script: func(c *rtConn) {
				c.handshake("12121212-0000-4000-8000-000000000001", nil, []string{testChannel})
				_ = c.waitClosed(5 * time.Second)
			},
			check: func(err error) bool {
				var de *SubscriptionDeniedError
				return errors.As(err, &de) && de.Channels[0] == testChannel
			},
		},
		"protocol violation close": {
			script: func(c *rtConn) {
				c.handshake("13131313-0000-4000-8000-000000000001", nil, nil)
				_ = c.ws.Close(websocket.StatusCode(4400), "PROTOCOL_VIOLATION")
			},
			check: func(err error) bool {
				var ce *RealtimeCloseError
				return errors.As(err, &ce) && ce.Reason == CloseProtocolViolation && ce.Code == 4400 && !ce.Retryable()
			},
		},
		"credentials refused repeatedly": {
			script: func(c *rtConn) {
				hello := c.next("hello", 5*time.Second)
				c.send("error", hello["frameId"].(string), nil, nil, map[string]any{"code": "SESSION_REVOKED", "detail": "revoked"})
				_ = c.ws.Close(websocket.StatusCode(4401), "UNAUTHENTICATED")
			},
			check: func(err error) bool {
				var re *RealtimeError
				return errors.As(err, &re) && re.Code == RealtimeErrSessionRevoked
			},
		},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			m := newMockAPI(t)
			srv := newRTServer(t, m, func(n int, c *rtConn) { tc.script(c) })
			c, _ := m.newTestClient(t, nil)
			rc := newRealtime(t, c, func(ctx context.Context, ev *Event) error { return nil }, nil)
			_, done := runInBackground(rc)
			err := waitDone(t, done)
			if !tc.check(err) {
				t.Fatalf("Run = %T %v", err, err)
			}
			if name == "credentials refused repeatedly" && srv.count() != maxConsecutiveAuthRejections+1 {
				t.Fatalf("connections = %d, want %d", srv.count(), maxConsecutiveAuthRejections+1)
			}
		})
	}
}

func TestRealtimeEndpointRules(t *testing.T) {
	m := newMockAPI(t)
	c, _ := m.newTestClient(t, nil)
	h := func(context.Context, *Event) error { return nil }
	if _, err := c.NewRealtimeClient(RealtimeConfig{Handler: h, URL: "wss://api.example.test/realtime?token=x"}); err == nil {
		t.Error("a query string in the realtime URL was accepted")
	}
	if _, err := c.NewRealtimeClient(RealtimeConfig{Handler: h, URL: "ws://api.example.test/realtime"}); err == nil {
		t.Error("plain ws to a non-loopback host was accepted")
	}
	if _, err := c.NewRealtimeClient(RealtimeConfig{Handler: h, Channels: []string{"bad channel"}}); err == nil {
		t.Error("an invalid channel was accepted")
	}
	base, _ := parseBaseURL("https://api.example.test/prefix")
	u, err := realtimeEndpoint(base, "")
	if err != nil || u.String() != "wss://api.example.test/prefix/realtime" {
		t.Errorf("default endpoint = %v, %v", u, err)
	}
	// The channel ref must be a CUID or UUID, as on the server; an `app_…` id (or an OAuth client_id) is refused.
	if _, err := c.NewRealtimeClient(RealtimeConfig{Handler: h, Channels: []string{"partner:application:app_123"}}); err == nil {
		t.Error("a non-public-reference channel ref was accepted")
	}
	for _, ok := range []string{"partner:application:" + testAppID, "partner:application:c" + strings.Repeat("a1", 12)} {
		if !isChannelRef(ok) {
			t.Errorf("%s refused", ok)
		}
	}
	rc, err := c.NewRealtimeClient(RealtimeConfig{Handler: h, ApplicationID: "app_123"})
	if err != nil {
		t.Fatal(err)
	}
	if err := rc.Run(ctxTimeout(t, 5*time.Second)); err == nil || !strings.Contains(err.Error(), "CUID or UUID") {
		t.Errorf("Run with an app_ id = %v", err)
	}
	if !nonRetryableCloseReasons[WebSocketCloseReason(4413)] {
		t.Error("4413 FRAME_TOO_LARGE must not be retried")
	}
	if WebSocketCloseReason(4440) != CloseConnectionLifetimeExceeded || WebTransportCloseReason(3) != CloseUnauthenticated {
		t.Error("close code tables are wrong")
	}
}

func TestFrameValidationMirrorsTheServer(t *testing.T) {
	good := `{"protocolVersion":1,"type":"event","frameId":"42","sentAt":"2026-12-01T10:00:00.000Z","channel":"partner:application:x","seq":3,"correlationId":null,"payload":{"a":1},"extra":true}`
	if _, err := parseServerFrame([]byte(good)); err != nil {
		t.Fatalf("valid frame refused: %v", err)
	}
	for name, raw := range map[string]string{
		"client type":    `{"protocolVersion":1,"type":"hello","frameId":"1","sentAt":"2026-12-01T10:00:00.000Z","channel":null,"seq":null,"correlationId":null,"payload":{}}`,
		"bad sentAt":     `{"protocolVersion":1,"type":"pong","frameId":"1","sentAt":"2026-12-01T10:00:00Z","channel":null,"seq":null,"correlationId":null,"payload":{}}`,
		"seq no channel": `{"protocolVersion":1,"type":"event","frameId":"1","sentAt":"2026-12-01T10:00:00.000Z","channel":null,"seq":1,"correlationId":null,"payload":{}}`,
		"negative seq":   `{"protocolVersion":1,"type":"event","frameId":"1","sentAt":"2026-12-01T10:00:00.000Z","channel":"a:b:c","seq":-1,"correlationId":null,"payload":{}}`,
		"bad frameId":    `{"protocolVersion":1,"type":"pong","frameId":"has space","sentAt":"2026-12-01T10:00:00.000Z","channel":null,"seq":null,"correlationId":null,"payload":{}}`,
		"no version":     `{"type":"pong","frameId":"1","sentAt":"2026-12-01T10:00:00.000Z","channel":null,"seq":null,"correlationId":null,"payload":{}}`,
		"not json":       `nope`,
	} {
		if _, err := parseServerFrame([]byte(raw)); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
	ch := "partner:application:x"
	seq := int64(3)
	b, err := buildClientFrame("ack", "c-1", &ch, &seq, nil, time.Date(2026, 12, 1, 10, 0, 0, 123456789, time.UTC))
	if err != nil || string(b) != `{"protocolVersion":1,"type":"ack","frameId":"c-1","sentAt":"2026-12-01T10:00:00.123Z","channel":"partner:application:x","seq":3,"correlationId":null,"payload":{}}` {
		t.Fatalf("ack frame = %s, %v", b, err)
	}
	if _, err := buildClientFrame("ack", "c-2", nil, &seq, nil, time.Now()); err == nil {
		t.Fatal("seq without channel accepted")
	}
}
