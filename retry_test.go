package evvapartner

import (
	"context"
	"errors"
	"net"
	"net/http"
	"regexp"
	"strings"
	"sync"
	"testing"
	"time"
)

var uuidV4 = regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$`)

// sequence answers successive requests with the given statuses (the last one repeats) and counts them.
type sequence struct {
	mu       sync.Mutex
	statuses []int
	headers  []http.Header
	n        int
}

func (s *sequence) handler(retryAfter string, okBody any) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		s.mu.Lock()
		i := s.n
		s.n++
		s.headers = append(s.headers, r.Header.Clone())
		status := s.statuses[min(i, len(s.statuses)-1)]
		s.mu.Unlock()
		if status/100 == 2 {
			writeJSON(w, status, okBody)
			return
		}
		if retryAfter != "" {
			w.Header().Set("Retry-After", retryAfter)
		}
		writeJSON(w, status, map[string]any{"code": "TEMPORARY", "error": "try again", "requestId": "srv-req"})
	}
}

func (s *sequence) count() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.n
}

func TestSafeMethodIsRetriedAndRetryAfterHonoured(t *testing.T) {
	m := newMockAPI(t)
	seq := &sequence{statuses: []int{503, 503, 200}}
	m.handle("GET", opGetApplicationMe.Path, seq.handler("2", map[string]any{"application": map[string]any{"id": testAppID}}))
	c, rec := m.newTestClient(t, nil)
	app, err := c.App.Me(ctxTimeout(t, 5*time.Second))
	if err != nil {
		t.Fatalf("Me: %v", err)
	}
	if app.ID != testAppID || seq.count() != 3 {
		t.Fatalf("id=%q attempts=%d", app.ID, seq.count())
	}
	delays := rec.all()
	if len(delays) != 2 {
		t.Fatalf("delays = %v", delays)
	}
	for _, d := range delays {
		if d < 2*time.Second {
			t.Fatalf("waited %v, less than Retry-After 2s", d)
		}
	}
	// One X-Request-Id per logical call, reused by every retry.
	first := seq.headers[0].Get("X-Request-Id")
	if !uuidV4.MatchString(first) || seq.headers[1].Get("X-Request-Id") != first || seq.headers[2].Get("X-Request-Id") != first {
		t.Fatalf("request ids = %q %q %q", first, seq.headers[1].Get("X-Request-Id"), seq.headers[2].Get("X-Request-Id"))
	}
	// A caller-supplied id is used when the server would adopt it, replaced otherwise.
	seq2 := &sequence{statuses: []int{200}}
	m.handle("GET", opGetApplicationCapabilities.Path, seq2.handler("", map[string]any{}))
	_, _ = c.Do(ctxTimeout(t, 5*time.Second), "GET", opGetApplicationCapabilities.Path, nil, nil, nil, WithRequestID("trace-42.a_b"))
	_, _ = c.Do(ctxTimeout(t, 5*time.Second), "GET", opGetApplicationCapabilities.Path, nil, nil, nil, WithRequestID("bad id with spaces"))
	if seq2.headers[0].Get("X-Request-Id") != "trace-42.a_b" || !uuidV4.MatchString(seq2.headers[1].Get("X-Request-Id")) {
		t.Fatalf("request ids = %q %q", seq2.headers[0].Get("X-Request-Id"), seq2.headers[1].Get("X-Request-Id"))
	}
	if ua := seq.headers[0].Get("User-Agent"); !strings.HasPrefix(ua, "evva-partner-sdk-go/"+Version) {
		t.Fatalf("User-Agent = %q", ua)
	}
	if seq.headers[0].Get("Idempotency-Key") != "" {
		t.Fatal("a GET must not carry an Idempotency-Key")
	}
}

func TestMutationWithoutIdempotencyKeyIsNeverRetried(t *testing.T) {
	m := newMockAPI(t)
	seq := &sequence{statuses: []int{503, 200}}
	m.handle("POST", "/partner/v1/accounts/cr1/conversations/cv1/messages", seq.handler("", map[string]any{}))
	c, rec := m.newTestClient(t, nil)
	_, err := c.Messages.SendText(ctxTimeout(t, 5*time.Second), "cr1", "cv1", "hi", WithoutIdempotencyKey())
	var se *ServerError
	if !errors.As(err, &se) || se.StatusCode != 503 {
		t.Fatalf("err = %v, want ServerError 503", err)
	}
	if seq.count() != 1 || len(rec.all()) != 0 {
		t.Fatalf("attempts = %d, sleeps = %d; a keyless mutation must be sent exactly once", seq.count(), len(rec.all()))
	}
	if seq.headers[0].Get("Idempotency-Key") != "" {
		t.Fatal("WithoutIdempotencyKey still sent a key")
	}
}

func TestMutationWithIdempotencyKeyIsRetriedWithTheSameKey(t *testing.T) {
	m := newMockAPI(t)
	seq := &sequence{statuses: []int{502, 504, 201}}
	m.handle("POST", "/partner/v1/accounts/cr1/conversations/cv1/messages", seq.handler("", map[string]any{"message": map[string]any{"id": "m1", "body": "hi"}}))
	c, _ := m.newTestClient(t, nil)
	msg, err := c.Messages.SendText(ctxTimeout(t, 5*time.Second), "cr1", "cv1", "hi")
	if err != nil || msg.ID != "m1" {
		t.Fatalf("msg=%v err=%v", msg, err)
	}
	key := seq.headers[0].Get("Idempotency-Key")
	if !uuidV4.MatchString(key) {
		t.Fatalf("auto key %q is not a UUID v4", key)
	}
	for i, h := range seq.headers {
		if h.Get("Idempotency-Key") != key {
			t.Fatalf("attempt %d key = %q, want %q", i+1, h.Get("Idempotency-Key"), key)
		}
	}

	seq2 := &sequence{statuses: []int{201}}
	m.handle("POST", "/partner/v1/accounts/cr1/conversations/cv2/messages", seq2.handler("", map[string]any{"message": map[string]any{"id": "m2"}}))
	if _, err := c.Messages.SendText(ctxTimeout(t, 5*time.Second), "cr1", "cv2", "hi", WithIdempotencyKey("my-key-1")); err != nil {
		t.Fatal(err)
	}
	if got := seq2.headers[0].Get("Idempotency-Key"); got != "my-key-1" {
		t.Fatalf("explicit key = %q", got)
	}
}

func TestIdempotencyInProgressIsRetriedButKeyReuseIsNot(t *testing.T) {
	m := newMockAPI(t)
	var n int
	var mu sync.Mutex
	m.handle("POST", "/partner/v1/accounts/cr1/conversations/cv1/messages", func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		n++
		first := n == 1
		mu.Unlock()
		if first {
			w.Header().Set("Retry-After", "1")
			writeJSON(w, 409, map[string]any{"code": CodeIdempotencyInProgress, "error": "in progress"})
			return
		}
		writeJSON(w, 200, map[string]any{"message": map[string]any{"id": "m1"}})
	})
	m.handle("POST", "/partner/v1/accounts/cr1/conversations/cv2/messages", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, 409, map[string]any{"code": CodeIdempotencyKeyReused, "error": "different request", "details": map[string]any{"key": "k"}})
	})
	c, rec := m.newTestClient(t, nil)
	ctx := ctxTimeout(t, 5*time.Second)
	if _, err := c.Messages.SendText(ctx, "cr1", "cv1", "hi"); err != nil {
		t.Fatalf("in-progress should be retried: %v", err)
	}
	if d := rec.all(); len(d) != 1 || d[0] < time.Second {
		t.Fatalf("delays = %v", d)
	}
	_, err := c.Messages.SendText(ctx, "cr1", "cv2", "hi")
	var idem *IdempotencyConflictError
	var conflict *ConflictError
	if !errors.As(err, &idem) || idem.InProgress() || !errors.As(err, &conflict) || string(idem.Details) == "" {
		t.Fatalf("err = %v, want IdempotencyConflictError (also a ConflictError) with details", err)
	}
	if Retryable(err) {
		t.Fatal("IDEMPOTENCY_KEY_REUSED must not be retryable")
	}
}

func TestRetryAfterBeyondTheCapIsReturnedNotWaited(t *testing.T) {
	m := newMockAPI(t)
	seq := &sequence{statuses: []int{429}}
	m.handle("GET", opGetApplicationMe.Path, seq.handler("3600", nil))
	c, rec := m.newTestClient(t, nil)
	_, err := c.App.Me(ctxTimeout(t, 5*time.Second))
	var rl *RateLimitedError
	if !errors.As(err, &rl) || rl.RetryAfter != time.Hour {
		t.Fatalf("err = %v, want RateLimitedError with RetryAfter 1h", err)
	}
	if seq.count() != 1 || len(rec.all()) != 0 {
		t.Fatalf("attempts=%d sleeps=%d", seq.count(), len(rec.all()))
	}
}

func TestMaxAttemptsIsRespected(t *testing.T) {
	m := newMockAPI(t)
	seq := &sequence{statuses: []int{500}}
	m.handle("GET", opGetApplicationMe.Path, seq.handler("", nil))
	c, _ := m.newTestClient(t, func(cfg *Config) { cfg.Retry.MaxAttempts = 3 })
	_, err := c.App.Me(ctxTimeout(t, 5*time.Second))
	var se *ServerError
	if !errors.As(err, &se) || seq.count() != 3 {
		t.Fatalf("err=%v attempts=%d, want ServerError after 3", err, seq.count())
	}
	seq2 := &sequence{statuses: []int{500}}
	m.handle("GET", opGetApplicationCapabilities.Path, seq2.handler("", nil))
	_, _ = c.Do(ctxTimeout(t, 5*time.Second), "GET", opGetApplicationCapabilities.Path, nil, nil, nil, WithMaxAttempts(1))
	if seq2.count() != 1 {
		t.Fatalf("WithMaxAttempts(1) made %d attempts", seq2.count())
	}
}

func TestNetworkErrorsAreRetriedForSafeCalls(t *testing.T) {
	m := newMockAPI(t)
	var mu sync.Mutex
	n := 0
	m.handle("GET", opGetApplicationMe.Path, func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		n++
		first := n == 1
		mu.Unlock()
		if first {
			conn, _, err := w.(http.Hijacker).Hijack()
			if err == nil {
				_ = conn.Close() // reset mid-request
			}
			return
		}
		writeJSON(w, 200, map[string]any{"application": map[string]any{"id": testAppID}})
	})
	c, _ := m.newTestClient(t, nil)
	if _, err := c.App.Me(ctxTimeout(t, 5*time.Second)); err != nil {
		t.Fatalf("Me: %v", err)
	}

	// Nothing listens here: every attempt fails with a NetworkError.
	ln, _ := net.Listen("tcp", "127.0.0.1:0")
	addr := ln.Addr().String()
	_ = ln.Close()
	c2, err := NewClient(Config{BaseURL: "http://" + addr, ClientID: "a", TokenSource: StaticTokenSource("evpa_test_x"),
		Retry: RetryPolicy{MaxAttempts: 2, BaseDelay: time.Millisecond}})
	if err != nil {
		t.Fatal(err)
	}
	_, err = c2.App.Me(ctxTimeout(t, 5*time.Second))
	var ne *NetworkError
	if !errors.As(err, &ne) || ne.RequestID == "" || !Retryable(err) {
		t.Fatalf("err = %v, want NetworkError with request id", err)
	}
}

func TestCanceledContextStopsRetrying(t *testing.T) {
	m := newMockAPI(t)
	seq := &sequence{statuses: []int{503}}
	m.handle("GET", opGetApplicationMe.Path, seq.handler("", nil))
	ctx, cancel := context.WithCancel(context.Background())
	c, _ := m.newTestClient(t, func(cfg *Config) {
		cfg.sleep = func(ctx context.Context, d time.Duration) error {
			cancel()
			return context.Canceled
		}
	})
	_, err := c.App.Me(ctx)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("err = %v, want context.Canceled", err)
	}
	var se *ServerError
	if !errors.As(err, &se) {
		t.Fatalf("err = %v, should still carry the last API error", err)
	}
	if seq.count() != 1 {
		t.Fatalf("attempts = %d, want 1", seq.count())
	}
}

func TestErrorEnvelopeMapsToTypedErrors(t *testing.T) {
	m := newMockAPI(t)
	m.madeUpPaths = true
	cases := []struct {
		status int
		code   string
		check  func(error) bool
	}{
		{400, "INVALID_REQUEST", func(e error) bool { var x *ValidationError; return errors.As(e, &x) }},
		{422, "UNPROCESSABLE", func(e error) bool { var x *ValidationError; return errors.As(e, &x) }},
		{403, "FORBIDDEN", func(e error) bool { var x *PermissionError; return errors.As(e, &x) }},
		{404, "NOT_FOUND", func(e error) bool { var x *NotFoundError; return errors.As(e, &x) }},
		{409, "LEASE_STALE", func(e error) bool {
			var x *ConflictError
			var y *IdempotencyConflictError
			return errors.As(e, &x) && !errors.As(e, &y)
		}},
		{409, CodeLeaseHeld, func(e error) bool {
			var x *LeaseHeldError
			var y *ConflictError
			return errors.As(e, &x) && errors.As(e, &y)
		}},
		{409, CodeStaleFencingToken, func(e error) bool { var x *StaleFencingTokenError; return errors.As(e, &x) }},
		{409, CodeConversationAdvanced, func(e error) bool { var x *ConversationAdvancedError; return errors.As(e, &x) }},
		{409, CodeAutomationPaused, func(e error) bool { var x *AutomationPausedError; return errors.As(e, &x) }},
		{410, CodeCursorExpired, func(e error) bool { var x *CursorExpiredError; return errors.As(e, &x) }},
		{410, CodeWebhooksMoved, func(e error) bool { var x *WebhooksMovedError; return errors.As(e, &x) }},
		{429, "RATE_LIMITED", func(e error) bool { var x *RateLimitedError; return errors.As(e, &x) }},
		{500, "INTERNAL", func(e error) bool { var x *ServerError; return errors.As(e, &x) }},
	}
	c, _ := m.newTestClient(t, func(cfg *Config) { cfg.Retry.MaxAttempts = 1 })
	for _, tc := range cases {
		path := "/partner/v1/e" + tc.code
		status, code := tc.status, tc.code
		m.handle("GET", path, func(w http.ResponseWriter, r *http.Request) {
			writeJSON(w, status, map[string]any{"code": code, "error": "msg " + code, "details": map[string]any{"f": []string{"bad"}}, "requestId": "rid-" + code})
		})
		_, err := c.Do(ctxTimeout(t, 5*time.Second), "GET", path, nil, nil, nil)
		if !tc.check(err) {
			t.Errorf("%d %s: got %T %v", tc.status, tc.code, err, err)
			continue
		}
		var apiErr *APIError
		if !errors.As(err, &apiErr) || apiErr.Code != code || apiErr.RequestID != "rid-"+code || apiErr.Message != "msg "+code ||
			!strings.Contains(string(apiErr.Details), "bad") || apiErr.StatusCode != status {
			t.Errorf("%d %s: APIError = %+v", tc.status, tc.code, apiErr)
		}
		if !strings.Contains(err.Error(), "rid-"+code) {
			t.Errorf("error text should carry the request id: %s", err)
		}
	}
}

func TestRetryAfterParsing(t *testing.T) {
	now := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	if d := parseRetryAfter("7", now); d != 7*time.Second {
		t.Errorf("seconds: %v", d)
	}
	if d := parseRetryAfter(now.Add(90*time.Second).Format(http.TimeFormat), now); d != 90*time.Second {
		t.Errorf("http-date: %v", d)
	}
	for _, v := range []string{"", "-3", "soon", now.Add(-time.Minute).Format(http.TimeFormat)} {
		if d := parseRetryAfter(v, now); d != 0 {
			t.Errorf("%q: %v, want 0", v, d)
		}
	}
}

func TestFullJitterStaysWithinTheExponentialCeiling(t *testing.T) {
	for retry := 1; retry <= 10; retry++ {
		ceiling := min(10*time.Millisecond<<(retry-1), 200*time.Millisecond)
		for i := 0; i < 200; i++ {
			if d := fullJitter(retry, 10*time.Millisecond, 200*time.Millisecond); d < 0 || d > ceiling {
				t.Fatalf("retry %d: %v outside [0, %v]", retry, d, ceiling)
			}
		}
	}
}
