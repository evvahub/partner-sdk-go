package evvapartner

// Parity and conformance. Owner:. contract-manifest.json must say exactly what this SDK does; the webhook verdicts come
// from the ONE fixture every SDK tests against.

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"math/rand/v2"
	"net/http"
	"os"
	"path/filepath"
	"reflect"
	"regexp"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"go.evvahub.com/partner/model"
)

func TestContractManifestFileEqualsTheOperationTable(t *testing.T) {
	raw, err := os.ReadFile("contract-manifest.json")
	if err != nil {
		t.Fatal(err)
	}
	var onDisk Manifest
	if err := json.Unmarshal(raw, &onDisk); err != nil {
		t.Fatal(err)
	}
	want := ContractManifest()
	if !reflect.DeepEqual(onDisk, want) {
		got, _ := json.MarshalIndent(want, "", "  ")
		t.Fatalf("contract-manifest.json differs from ContractManifest(); regenerate it from the code:\n%s", got)
	}
	if want.SDK != "go" || want.Version != Version {
		t.Fatalf("sdk/version = %s/%s", want.SDK, want.Version)
	}
	ids := make([]string, len(want.Operations))
	for i, op := range want.Operations {
		ids[i] = op.OperationID
	}
	if !sort.StringsAreSorted(ids) || !sort.StringsAreSorted(want.Realtime.FrameTypes) {
		t.Fatal("manifest lists are not in canonical order")
	}
	seen := map[string]bool{}
	for _, id := range ids {
		if seen[id] {
			t.Fatalf("duplicate operation %s", id)
		}
		seen[id] = true
	}
}

func TestEveryOperationOfTheTableIsSentByTheSDK(t *testing.T) {
	contract, err := os.ReadFile("contract_gen.go")
	if err != nil {
		t.Fatal(err)
	}
	declared := regexp.MustCompile(`\b(op[A-Z]\w*)\s*=\s*contractOperation\{`).FindAllStringSubmatch(string(contract), -1)
	if len(declared) != len(contractOperations) {
		t.Fatalf("%d op* declarations, %d entries in contractOperations", len(declared), len(contractOperations))
	}
	files, _ := filepath.Glob("*.go")
	var code strings.Builder
	for _, f := range files {
		if strings.HasSuffix(f, "_test.go") || f == "contract_gen.go" {
			continue
		}
		b, _ := os.ReadFile(f)
		code.Write(b)
	}
	var unused []string
	for _, m := range declared {
		name := m[1]
		used := strings.Contains(code.String(), name+".") || strings.Contains(code.String(), name+",") || strings.Contains(code.String(), name+")")
		if !used {
			unused = append(unused, name)
		}
	}
	if len(unused) > 0 {
		t.Fatalf("operations in the table that the SDK never sends: %v", unused)
	}
}

type webhookVector struct {
	Name    string            `json:"name"`
	Secrets []string          `json:"secrets"`
	Headers map[string]string `json:"headers"`
	Body    string            `json:"body"`
	Now     int64             `json:"now"`
	Expect  string            `json:"expect"`
	ID      string            `json:"id"`
	EventID string            `json:"eventId"`
	Type    string            `json:"type"`
}

type webhookFixture struct {
	Scheme           string `json:"scheme"`
	ToleranceSeconds int    `json:"toleranceSeconds"`
	Reasons          []string
	Signing          []struct {
		Name, Secret, ID, Body, Signature string
		Timestamp                         int64
	} `json:"signing"`
	Verification []webhookVector `json:"verification"`
	Payload      []webhookVector `json:"payload"`
	Responses    map[string]int  `json:"responses"`
}

func loadWebhookFixture(t *testing.T) webhookFixture {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join("testdata", "webhook-vectors.json"))
	if err != nil {
		t.Fatalf("the shared webhook vectors are part of the repository: %v", err)
	}
	var f webhookFixture
	if err := json.Unmarshal(raw, &f); err != nil {
		t.Fatal(err)
	}
	return f
}

// webhookReason maps this SDK's sentinel errors onto the shared refusal codes (WebhookFailureReason).
func webhookReason(err error) string {
	if err == nil {
		return "ok"
	}
	if reason := WebhookFailureReason(err); reason != "" {
		return string(reason)
	}
	return "unclassified: " + err.Error()
}

func fixtureHeaders(v webhookVector) http.Header {
	h := http.Header{}
	for k, val := range v.Headers {
		h.Set(k, val)
	}
	return h
}

func TestSharedWebhookVectors(t *testing.T) {
	f := loadWebhookFixture(t)
	if f.Scheme != WebhookScheme || f.ToleranceSeconds != int(DefaultWebhookTolerance/time.Second) {
		t.Fatalf("fixture scheme %s tolerance %d", f.Scheme, f.ToleranceSeconds)
	}
	for _, v := range f.Signing {
		t.Run("signs: "+v.Name, func(t *testing.T) {
			got, err := SignWebhook(v.Secret, v.ID, time.Unix(v.Timestamp, 0), []byte(v.Body))
			if err != nil || got != v.Signature {
				t.Fatalf("SignWebhook = %q, %v; want %q", got, err, v.Signature)
			}
		})
	}
	verify := func(v webhookVector, parse bool) string {
		verifier, err := NewWebhookVerifier(v.Secrets, WithWebhookClock(func() time.Time { return time.Unix(v.Now, 0) }),
			WithWebhookTolerance(time.Duration(f.ToleranceSeconds)*time.Second))
		if err != nil {
			return webhookReason(err)
		}
		if parse {
			ev, err := verifier.Parse(fixtureHeaders(v), []byte(v.Body))
			if err == nil && (ev.EventID != v.EventID || ev.Type != v.Type) {
				return "parsed the wrong event"
			}
			return webhookReason(err)
		}
		return webhookReason(verifier.Verify(fixtureHeaders(v), []byte(v.Body)))
	}
	for _, v := range f.Verification {
		t.Run("verifies: "+v.Name, func(t *testing.T) {
			if got := verify(v, false); got != v.Expect {
				t.Fatalf("verdict = %s, want %s", got, v.Expect)
			}
		})
	}
	for _, v := range f.Payload {
		t.Run("parses: "+v.Name, func(t *testing.T) {
			if got := verify(v, true); got != v.Expect {
				t.Fatalf("verdict = %s, want %s", got, v.Expect)
			}
		})
	}
}

func TestOperationsAddedForParity(t *testing.T) {
	m := newMockAPI(t)
	var mu sync.Mutex
	var seen []string
	record := func(body any) http.HandlerFunc {
		return func(w http.ResponseWriter, r *http.Request) {
			mu.Lock()
			seen = append(seen, r.Method+" "+r.URL.Path+"?"+r.URL.RawQuery)
			mu.Unlock()
			writeJSON(w, 200, body)
		}
	}
	acc := "/partner/v1/accounts/cr1"
	m.handle("POST", acc+"/conversations/cv1/read", record(map[string]any{"id": "cv1", "lastMessageAt": nil, "unreadCount": 0}))
	m.handle("GET", acc+"/subscribers", record(map[string]any{"items": []map[string]any{{"subscriptionId": "s1"}}, "total": 1, "skip": 0, "take": 5}))
	m.handle("GET", acc+"/fan-lists", record(map[string]any{"totalFans": 0, "lists": []any{}, "custom": []any{}}))
	m.handle("GET", acc+"/fan-lists/vip", record(map[string]any{"listKey": "vip", "memberCount": 0, "nextCursor": nil, "items": []any{}}))
	m.handle("GET", acc+"/message-automations/NEW_SUBSCRIBER/history", record(map[string]any{"rule": nil, "sends": []map[string]any{{"at": "t"}}}))
	c, _ := m.newTestClient(t, nil)
	ctx := ctxTimeout(t, 5*time.Second)

	state, err := c.Conversations.MarkRead(ctx, "cr1", "cv1")
	if err != nil || state.ID != "cv1" || state.UnreadCount != 0 {
		t.Fatalf("MarkRead = %+v, %v", state, err)
	}
	if subs, err := c.Subscribers.List("cr1", &ListOptions{Limit: 5}).Collect(ctx, 0); err != nil || len(subs) != 1 {
		t.Fatalf("Subscribers = %v, %v", subs, err)
	}
	if _, err := c.Subscribers.FanLists(ctx, "cr1"); err != nil {
		t.Fatal(err)
	}
	if fl, err := c.Subscribers.FanList(ctx, "cr1", "vip", nil); err != nil || fl.ListKey != "vip" {
		t.Fatalf("FanList = %+v, %v", fl, err)
	}
	if hist, err := c.Automations.History(ctx, "cr1", "NEW_SUBSCRIBER"); err != nil || len(hist.Sends) != 1 {
		t.Fatalf("History = %+v, %v", hist, err)
	}
	mu.Lock()
	defer mu.Unlock()
	want := []string{
		"POST " + acc + "/conversations/cv1/read?",
		"GET " + acc + "/subscribers?take=5", // openapi listSubscribers pages with take (+ cursor)
		"GET " + acc + "/fan-lists?",
		"GET " + acc + "/fan-lists/vip?",
		"GET " + acc + "/message-automations/NEW_SUBSCRIBER/history?",
	}
	if !reflect.DeepEqual(seen, want) {
		t.Fatalf("requests = %v", seen)
	}
	// Parity (TypeScript reference): markConversationRead declares no Idempotency-Key and no body — none is sent.
	for _, r := range m.recorded() {
		if r.Method == "POST" && (r.Header.Get(headerIdempotencyKey) != "" || len(m.bodyOf(r)) != 0) {
			t.Fatalf("MarkRead sent key %q and body %q", r.Header.Get(headerIdempotencyKey), m.bodyOf(r))
		}
	}
}

func TestApprovalRequiredIsAnErrorAndTheResendCarriesTheApprovalID(t *testing.T) {
	m := newMockAPI(t)
	var mu sync.Mutex
	var approvals []string
	m.handle("POST", "/partner/v1/accounts/cr1/conversations/cv1/paid-messages", func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		approvals = append(approvals, r.Header.Get(headerApprovalID))
		mu.Unlock()
		if r.Header.Get(headerApprovalID) == "" {
			writeJSON(w, 202, map[string]any{"code": "APPROVAL_REQUIRED", "error": "approval required", "approvalId": "apr_1",
				"status": "PENDING", "reason": "NO_POLICY", "expiresAt": "2026-12-03T10:00:00.000Z", "requestId": "rq"})
			return
		}
		writeJSON(w, 201, map[string]any{"messageRef": "m1", "paid": map[string]any{}, "authorship": "AI_AUTOMATED", "quote": map[string]any{}})
	})
	m.handle("POST", "/partner/v1/accounts/cr1/mass-messages/mm1/queue", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, 202, map[string]any{"massMessage": map[string]any{"id": "mm1", "status": "QUEUED"}})
	})
	c, _ := m.newTestClient(t, nil)
	ctx := ctxTimeout(t, 5*time.Second)
	in := PaidMessageInput{Price: Money{Minor: "500", Currency: "USD"}, Attachments: []PaidAttachment{{MediaAssetID: "ma1"}}}

	_, err := c.PaidMessages.Send(ctx, "cr1", "cv1", in)
	var pending *ApprovalRequiredError
	if !errors.As(err, &pending) || pending.ApprovalID != "apr_1" || pending.StatusCode != 202 || Retryable(err) || pending.Status != "PENDING" ||
		pending.Reason != "NO_POLICY" || pending.ExpiresAt == nil {
		t.Fatalf("err = %T %v", err, err)
	}
	msg, err := c.PaidMessages.Send(ctx, "cr1", "cv1", in, WithApprovalID(pending.ApprovalID))
	if err != nil || msg.MessageRef != "m1" {
		t.Fatalf("resend = %+v, %v", msg, err)
	}
	mu.Lock()
	if !reflect.DeepEqual(approvals, []string{"", "apr_1"}) {
		t.Fatalf("approval headers = %v (a 202 must not be retried)", approvals)
	}
	mu.Unlock()
	// Any other 202 body is an ordinary success.
	if mm, err := c.MassMessages.Queue(ctx, "cr1", "mm1", QueueMassMessageInput{}); err != nil || mm.Status != "QUEUED" {
		t.Fatalf("Queue = %+v, %v", mm, err)
	}
}

func TestRevokeIsRetriedLikeATokenRequest(t *testing.T) {
	m := newMockAPI(t)
	var mu sync.Mutex
	calls := 0
	m.handleRaw(opRevokeToken.Path, func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		calls++
		n := calls
		mu.Unlock()
		if n == 1 {
			writeJSON(w, 503, map[string]any{"code": "TEMPORARILY_UNAVAILABLE", "error": "try again"})
			return
		}
		_ = r.ParseForm()
		if r.PostForm.Get("token_type_hint") != "access_token" || r.PostForm.Get("token") == "" {
			w.WriteHeader(400)
			return
		}
		w.WriteHeader(200)
	})
	meRoute(m)
	c, _ := m.newTestClient(t, nil)
	if _, err := c.App.Me(ctxTimeout(t, 5*time.Second)); err != nil {
		t.Fatal(err)
	}
	src, ok := c.TokenSource().(*ClientCredentialsTokenSource)
	if !ok {
		t.Fatalf("token source is %T", c.TokenSource())
	}
	if err := src.Revoke(context.Background()); err != nil {
		t.Fatal(err)
	}
	mu.Lock()
	defer mu.Unlock()
	if calls != 2 {
		t.Fatalf("revocation attempts = %d, want 2", calls)
	}
}

// withHalfJitter pins fullJitter to the middle of its range for one test.
func withHalfJitter(t *testing.T) {
	t.Helper()
	jitterSource.Store(func(n int64) int64 { return n / 2 })
	t.Cleanup(func() { jitterSource.Store(func(n int64) int64 { return rand.Int64N(n) }) })
}

func TestBackoffContractIsExponentialFullJitterCappedAndHonoursRetryAfter(t *testing.T) {
	withHalfJitter(t)
	p := RetryPolicy{BaseDelay: 250 * time.Millisecond, MaxDelay: time.Second}.withDefaults()
	var got []time.Duration
	for n := 1; n <= 4; n++ {
		got = append(got, p.retryDelay(n, 0))
	}
	// The same numbers as the TypeScript and Python contract tests: 0.5 · min(max, base · 2^(n-1)).
	want := []time.Duration{125 * time.Millisecond, 250 * time.Millisecond, 500 * time.Millisecond, 500 * time.Millisecond}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("delays = %v, want %v", got, want)
	}
	// Retry-After (429/503 load shedding) is a floor plus a full jitter over one base step.
	if d := p.retryDelay(1, 2*time.Second); d != 2*time.Second+125*time.Millisecond {
		t.Fatalf("Retry-After delay = %v", d)
	}
	defaults := RetryPolicy{}.withDefaults()
	if defaults.MaxAttempts != 4 || defaults.BaseDelay != 250*time.Millisecond || defaults.MaxDelay != 20*time.Second || defaults.MaxRetryAfter != 60*time.Second {
		t.Fatalf("defaults = %+v", defaults)
	}
}

func TestTheFirstRealtimeReconnectIsJittered(t *testing.T) {
	withHalfJitter(t)
	// Run computes the first reconnect delay as fullJitter(1, ReconnectBaseDelay, ReconnectMaxDelay): never 0, so a
	// mass disconnect does not come back as one wave.
	if d := fullJitter(1, 500*time.Millisecond, 30*time.Second); d != 250*time.Millisecond {
		t.Fatalf("first reconnect delay = %v", d)
	}
	if d := fullJitter(20, 500*time.Millisecond, 30*time.Second); d != 15*time.Second {
		t.Fatalf("capped reconnect delay = %v", d)
	}
}

func TestContentAndProfileHitTheirRoutes(t *testing.T) {
	m := newMockAPI(t)
	acc := "/partner/v1/accounts/cr1"
	var mu sync.Mutex
	var seen []string
	ok := func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		seen = append(seen, r.Method+" "+r.URL.Path+"?"+r.URL.RawQuery)
		mu.Unlock()
		writeJSON(w, 200, map[string]any{"ok": true})
	}
	for _, route := range [][2]string{{"GET", acc + "/content"}, {"POST", acc + "/content"}, {"PATCH", acc + "/content/ct1"},
		{"PUT", acc + "/content/ct1/attachments/ma1"}, {"GET", acc + "/profile"}, {"PATCH", acc + "/profile"}} {
		m.handle(route[0], route[1], ok)
	}
	c, _ := m.newTestClient(t, nil)
	ctx := ctxTimeout(t, 5*time.Second)
	steps := []func() error{
		func() error {
			_, err := c.Content.List(ctx, "cr1", &model.ListContentParams{Take: 20, Status: model.ContentStatusDraft, Scheduled: "true"})
			return err
		},
		func() error {
			_, err := c.Content.Create(ctx, "cr1", model.CreateContentRequest{Title: "t", Body: model.Value("hello")})
			return err
		},
		func() error {
			_, err := c.Content.Update(ctx, "cr1", "ct1", model.UpdateContentRequest{Body: model.Null[string]()})
			return err
		},
		func() error { _, err := c.Content.AttachMedia(ctx, "cr1", "ct1", "ma1"); return err },
		func() error { _, err := c.Profile.Get(ctx, "cr1"); return err },
		func() error {
			_, err := c.Profile.Update(ctx, "cr1", model.UpdateProfileRequest{Bio: model.Value("x")})
			return err
		},
	}
	for i, step := range steps {
		if err := step(); err != nil {
			t.Fatalf("step %d: %v", i, err)
		}
	}
	mu.Lock()
	defer mu.Unlock()
	want := []string{"GET " + acc + "/content?scheduled=true&status=DRAFT&take=20", "POST " + acc + "/content?", "PATCH " + acc + "/content/ct1?",
		"PUT " + acc + "/content/ct1/attachments/ma1?", "GET " + acc + "/profile?", "PATCH " + acc + "/profile?"}
	if !reflect.DeepEqual(seen, want) {
		t.Fatalf("requests = %v", seen)
	}
	// An Idempotency-Key exactly where the specification declares it: createContent and updateContent do,
	// attachContentMedia and updateAccountProfile do not.
	keyed := map[string]bool{"POST " + acc + "/content": true, "PATCH " + acc + "/content/ct1": true}
	for _, r := range m.recorded() {
		if r.Method != "GET" && (r.Header.Get(headerIdempotencyKey) != "") != keyed[r.Method+" "+r.URL.Path] {
			t.Fatalf("%s %s: Idempotency-Key %q", r.Method, r.URL.Path, r.Header.Get(headerIdempotencyKey))
		}
	}
	// model.Nullable: Value sends the value, Null an explicit null (a PATCH clears), the zero value leaves it out.
	bodies := map[string]string{}
	for _, r := range m.recorded() {
		bodies[r.Method+" "+r.URL.Path] = string(m.bodyOf(r))
	}
	if b := bodies["POST "+acc+"/content"]; !strings.Contains(b, `"body":"hello"`) || strings.Contains(b, "teaser") {
		t.Fatalf("create body = %s", b)
	}
	if b := bodies["PATCH "+acc+"/content/ct1"]; b != `{"body":null}` {
		t.Fatalf("update body = %s", b)
	}
}

func TestServedQuotesPostTheSendBody(t *testing.T) {
	m := newMockAPI(t)
	var mu sync.Mutex
	var bodies []string
	quote := func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		mu.Lock()
		bodies = append(bodies, r.URL.Path+" "+string(b))
		mu.Unlock()
		writeJSON(w, 200, map[string]any{"quote": map[string]any{"price": map[string]any{"minor": "500", "currency": "USD"}, "alreadySold": []string{}, "economics": nil}})
	}
	m.handle("POST", "/partner/v1/accounts/cr1/conversations/cv1/paid-messages/quote", quote)
	m.handle("POST", "/partner/v1/accounts/cr1/paid-messages/quote", quote)
	c, _ := m.newTestClient(t, nil)
	ctx := ctxTimeout(t, 5*time.Second)
	in := PaidMessageInput{Price: Money{Minor: "500", Currency: "USD"}, Attachments: []PaidAttachment{{MediaAssetID: "ma1"}}}
	if q, err := c.PaidMessages.Quote(ctx, "cr1", "cv1", in); err != nil || q.Price.Minor != "500" {
		t.Fatalf("quote = %+v, %v", q, err)
	}
	if _, err := c.PaidMessages.QuoteCreatorPrice(ctx, "cr1", in); err != nil {
		t.Fatal(err)
	}
	mu.Lock()
	defer mu.Unlock()
	body := `{"price":{"minor":"500","currency":"USD"},"attachments":[{"mediaAssetId":"ma1"}]}`
	want := []string{"/partner/v1/accounts/cr1/conversations/cv1/paid-messages/quote " + body, "/partner/v1/accounts/cr1/paid-messages/quote " + body}
	if !reflect.DeepEqual(bodies, want) {
		t.Fatalf("quotes = %v", bodies)
	}
}
