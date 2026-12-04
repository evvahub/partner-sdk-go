package evvapartner

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"regexp"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"
)

// Fake, test-only credentials. Nothing here is a real secret.
const (
	testClientID     = "app_test_client"
	testClientSecret = "fake-secret-for-tests-only"
	testAppID        = "11111111-2222-4333-8444-555555555555"
)

// mockAPI is an httptest server standing in for the Partner API: a token endpoint that issues opaque tokens and
// checks client authentication, bearer validation on every other route, and per-test route handlers.
type mockAPI struct {
	t   *testing.T
	srv *httptest.Server

	mu         sync.Mutex
	tokenCalls int
	tokenSeq   int
	tokenTTL   int
	issued     map[string]bool
	tokenForms []url.Values
	tokenHdrs  []http.Header
	// tokenHook, when set, answers the token request instead of the default issuer (return false to fall through).
	tokenHook func(w http.ResponseWriter, r *http.Request, form url.Values) bool
	// clientAuth checks client authentication; the default accepts client_secret_basic with the test secret.
	clientAuth func(r *http.Request, form url.Values) error
	routes     map[string]http.HandlerFunc
	raw        map[string]http.HandlerFunc // unauthenticated, any method (storage, realtime)
	// fallback answers an authenticated request no route matches (default: 404).
	fallback http.HandlerFunc
	// madeUpPaths: the test calls made-up paths through the raw request loop (error mapping, re-authentication); the
	// public-shape check then judges only the requests that do name an operation.
	madeUpPaths bool
	requests    []*http.Request
	bodies      map[*http.Request][]byte
}

func newMockAPI(t *testing.T) *mockAPI {
	t.Helper()
	m := &mockAPI{t: t, tokenTTL: 900, issued: map[string]bool{}, routes: map[string]http.HandlerFunc{},
		raw: map[string]http.HandlerFunc{}, bodies: map[*http.Request][]byte{}}
	m.clientAuth = func(r *http.Request, _ url.Values) error {
		id, secret, ok := r.BasicAuth()
		if !ok {
			return fmt.Errorf("no basic auth")
		}
		id, _ = url.QueryUnescape(id)
		secret, _ = url.QueryUnescape(secret)
		if id != testClientID || secret != testClientSecret {
			return fmt.Errorf("bad client")
		}
		return nil
	}
	m.srv = httptest.NewServer(http.HandlerFunc(m.serve))
	t.Cleanup(m.srv.Close)
	return m
}

func (m *mockAPI) serve(w http.ResponseWriter, r *http.Request) {
	m.mu.Lock()
	rawHandler, isRaw := m.raw[r.URL.Path]
	m.mu.Unlock()
	if isRaw {
		rawHandler(w, r)
		return
	}
	if r.URL.Path == opIssueToken.Path {
		m.serveToken(w, r)
		return
	}
	body, _ := io.ReadAll(r.Body)
	r.Body = io.NopCloser(strings.NewReader(string(body)))
	if problem := publicShapeProblem(r, body); problem != "" && !(m.madeUpPaths && strings.HasSuffix(problem, "is no public operation")) {
		m.t.Errorf("the SDK sent what the public specification does not declare: %s", problem)
	}
	m.mu.Lock()
	m.requests = append(m.requests, r)
	m.bodies[r] = body
	tok := strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")
	valid := m.issued[tok]
	h := m.routes[r.Method+" "+r.URL.EscapedPath()]
	if h == nil {
		h = m.fallback
	}
	m.mu.Unlock()
	if !valid {
		w.Header().Set("WWW-Authenticate", `Bearer error="invalid_token"`)
		writeJSON(w, 401, map[string]any{"code": "UNAUTHENTICATED", "error": "invalid token"})
		return
	}
	if h == nil {
		writeJSON(w, 404, map[string]any{"code": "NOT_FOUND", "error": "no route " + r.Method + " " + r.URL.EscapedPath()})
		return
	}
	h(w, r)
}

func (m *mockAPI) serveToken(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		w.WriteHeader(405)
		return
	}
	if err := r.ParseForm(); err != nil {
		w.WriteHeader(400)
		return
	}
	form := r.PostForm
	m.mu.Lock()
	m.tokenCalls++
	m.tokenForms = append(m.tokenForms, form)
	m.tokenHdrs = append(m.tokenHdrs, r.Header.Clone())
	hook, auth := m.tokenHook, m.clientAuth
	m.mu.Unlock()
	if hook != nil && hook(w, r, form) {
		return
	}
	if form.Get("grant_type") != "client_credentials" {
		writeJSON(w, 400, map[string]any{"error": "unsupported_grant_type"})
		return
	}
	if err := auth(r, form); err != nil {
		writeJSON(w, 401, map[string]any{"error": "invalid_client", "error_description": err.Error()})
		return
	}
	m.mu.Lock()
	m.tokenSeq++
	tok := fmt.Sprintf("evpa_test_token%04d", m.tokenSeq)
	m.issued[tok] = true
	ttl := m.tokenTTL
	m.mu.Unlock()
	writeJSON(w, 200, map[string]any{"access_token": tok, "token_type": "Bearer", "expires_in": ttl, "scope": form.Get("scope")})
}

func (m *mockAPI) handle(method, path string, h http.HandlerFunc) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.routes[method+" "+path] = h
}

func (m *mockAPI) handleRaw(path string, h http.HandlerFunc) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.raw[path] = h
}

func (m *mockAPI) revokeAll() {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.issued = map[string]bool{}
}

func (m *mockAPI) calls() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.tokenCalls
}

func (m *mockAPI) recorded() []*http.Request {
	m.mu.Lock()
	defer m.mu.Unlock()
	return append([]*http.Request(nil), m.requests...)
}

func (m *mockAPI) bodyOf(r *http.Request) []byte {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.bodies[r]
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

// sleepRecorder replaces real sleeps so retry tests run instantly while recording the delays chosen.
type sleepRecorder struct {
	mu     sync.Mutex
	delays []time.Duration
}

func (s *sleepRecorder) sleep(ctx context.Context, d time.Duration) error {
	s.mu.Lock()
	s.delays = append(s.delays, d)
	s.mu.Unlock()
	return ctx.Err()
}

func (s *sleepRecorder) all() []time.Duration {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]time.Duration(nil), s.delays...)
}

// newTestClient builds a client against m with fast retries and the sleep recorder.
func (m *mockAPI) newTestClient(t *testing.T, mutate func(*Config)) (*Client, *sleepRecorder) {
	t.Helper()
	rec := &sleepRecorder{}
	cfg := Config{
		BaseURL:      m.srv.URL,
		ClientID:     testClientID,
		ClientSecret: Secret(testClientSecret),
		Retry:        RetryPolicy{BaseDelay: time.Millisecond, MaxDelay: 5 * time.Millisecond},
		Timeout:      5 * time.Second,
		sleep:        rec.sleep,
	}
	if mutate != nil {
		mutate(&cfg)
	}
	c, err := NewClient(cfg)
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	return c, rec
}

func basicAuthHeader(id, secret string) string {
	return "Basic " + base64.StdEncoding.EncodeToString([]byte(id+":"+secret))
}

// fakeClock is a manually advanced clock.
type fakeClock struct {
	mu sync.Mutex
	t  time.Time
}

func newFakeClock() *fakeClock { return &fakeClock{t: time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)} }

func (c *fakeClock) now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.t
}

func (c *fakeClock) advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.t = c.t.Add(d)
}

func ctxTimeout(t *testing.T, d time.Duration) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), d)
	t.Cleanup(cancel)
	return ctx
}

// ── PUBLIC SHAPE: nothing the public specification lacks is ever sent ──────────────────────────────────────────────

var (
	templatesOnce sync.Once
	templates     []opTemplate
)

type opTemplate struct {
	op       contractOperation
	re       *regexp.Regexp
	literals int
}

// publicShapeProblem judges one request against the public specification: it must be an operation of the table, and
// carry only the query parameters and top-level JSON body fields that operation declares (publicRequestShapes). It
// answers "" when the request conforms.
func publicShapeProblem(r *http.Request, body []byte) string {
	templatesOnce.Do(func() {
		for _, op := range contractOperations {
			segments := strings.Split(op.Path, "/")
			literals := 0
			for i, seg := range segments {
				if strings.HasPrefix(seg, "{") {
					segments[i] = `[^/]+`
				} else {
					segments[i] = regexp.QuoteMeta(seg)
					literals++
				}
			}
			templates = append(templates, opTemplate{op: op, re: regexp.MustCompile("^" + strings.Join(segments, "/") + "$"), literals: literals})
		}
	})
	path := r.URL.EscapedPath()
	if !strings.HasPrefix(path, "/partner/v1/") {
		return ""
	}
	var candidates []opTemplate
	for _, t := range templates {
		if t.op.Method == r.Method && t.re.MatchString(path) {
			candidates = append(candidates, t)
		}
	}
	if len(candidates) == 0 {
		return fmt.Sprintf("%s %s is no public operation", r.Method, path)
	}
	var problems []string
	for _, t := range candidates {
		shape := publicRequestShapes[t.op.ID]
		problem := ""
		for name := range r.URL.Query() {
			if !slices.Contains(shape.Query, name) {
				problem = fmt.Sprintf("%s: query parameter %q", t.op.ID, name)
				break
			}
		}
		if problem == "" && shape.BodyKnown && len(body) > 0 {
			var fields map[string]json.RawMessage
			if json.Unmarshal(body, &fields) == nil {
				for name := range fields {
					if !slices.Contains(shape.Body, name) {
						problem = fmt.Sprintf("%s: body field %q", t.op.ID, name)
						break
					}
				}
			}
		}
		if problem == "" {
			return ""
		}
		problems = append(problems, problem)
	}
	return strings.Join(problems, "; ")
}
