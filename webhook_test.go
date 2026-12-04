package evvapartner

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

// The published Standard Webhooks reference vector, read from THE shared fixture that the TypeScript, Python and PHP
// suites read too — no SDK keeps its own copy. parity_test.go runs every vector of the fixture; this file keeps the
// Go-specific cases (http.Header, the net/http Handler).
var (
	vectorSecret    string
	vectorID        string
	vectorTimestamp int64
	vectorBody      string
	vectorSignature string
)

func init() {
	raw, err := os.ReadFile(filepath.Join("testdata", "webhook-vectors.json"))
	if err != nil {
		panic("testdata/webhook-vectors.json: " + err.Error())
	}
	var f struct {
		Signing []struct {
			Secret, ID, Body, Signature string
			Timestamp                   int64
		} `json:"signing"`
	}
	if err := json.Unmarshal(raw, &f); err != nil || len(f.Signing) == 0 {
		panic("malformed webhook-vectors.json")
	}
	ref := f.Signing[0]
	vectorSecret, vectorID, vectorTimestamp, vectorBody, vectorSignature = ref.Secret, ref.ID, ref.Timestamp, ref.Body, ref.Signature
}

func vectorHeaders(sig string) http.Header {
	h := http.Header{}
	h.Set("webhook-id", vectorID)
	h.Set("webhook-timestamp", strconv.FormatInt(vectorTimestamp, 10))
	h.Set("webhook-signature", sig)
	return h
}

func verifierAt(t *testing.T, at time.Time, secrets ...string) *WebhookVerifier {
	t.Helper()
	v, err := NewWebhookVerifier(secrets, WithWebhookClock(func() time.Time { return at }))
	if err != nil {
		t.Fatal(err)
	}
	return v
}

func TestWebhookOfficialVectorVerifies(t *testing.T) {
	v := verifierAt(t, time.Unix(vectorTimestamp+10, 0), vectorSecret)
	if err := v.Verify(vectorHeaders(vectorSignature), []byte(vectorBody)); err != nil {
		t.Fatalf("official vector: %v", err)
	}
	sig, err := SignWebhook(vectorSecret, vectorID, time.Unix(vectorTimestamp, 0), []byte(vectorBody))
	if err != nil || sig != vectorSignature {
		t.Fatalf("SignWebhook = %q, %v; want %q", sig, err, vectorSignature)
	}
}

func TestWebhookTamperingIsRejected(t *testing.T) {
	v := verifierAt(t, time.Unix(vectorTimestamp, 0), vectorSecret)
	cases := map[string]struct {
		h    http.Header
		body string
	}{
		"tampered body": {vectorHeaders(vectorSignature), `{"test": 2432232315}`},
		"tampered id":   {func() http.Header { h := vectorHeaders(vectorSignature); h.Set("webhook-id", "msg_other"); return h }(), vectorBody},
		"tampered timestamp": {func() http.Header {
			h := vectorHeaders(vectorSignature)
			h.Set("webhook-timestamp", strconv.FormatInt(vectorTimestamp+1, 10))
			return h
		}(), vectorBody},
		"tampered signature": {vectorHeaders("v1,g0hM9SsE+OTPJTGt/tmIKtSyZlE3uFJELVlNIOLJ2OE="), vectorBody},
		"unknown version":    {vectorHeaders("v2," + vectorSignature[3:]), vectorBody},
		"wrong secret":       {vectorHeaders(vectorSignature), vectorBody},
	}
	for name, tc := range cases {
		verifier := v
		if name == "wrong secret" {
			verifier = verifierAt(t, time.Unix(vectorTimestamp, 0), "whsec_"+"QUJDREVGR0hJSktMTU5PUFFSU1RVVldY")
		}
		if err := verifier.Verify(tc.h, []byte(tc.body)); !errors.Is(err, ErrWebhookInvalidSignature) {
			t.Errorf("%s: err = %v, want ErrWebhookInvalidSignature", name, err)
		}
	}
}

func TestWebhookTimestampToleranceBothWays(t *testing.T) {
	body := []byte(vectorBody)
	h := vectorHeaders(vectorSignature)
	if err := verifierAt(t, time.Unix(vectorTimestamp+6*60, 0), vectorSecret).Verify(h, body); !errors.Is(err, ErrWebhookTimestampTooOld) {
		t.Errorf("6 min late: %v", err)
	}
	if err := verifierAt(t, time.Unix(vectorTimestamp-6*60, 0), vectorSecret).Verify(h, body); !errors.Is(err, ErrWebhookTimestampTooNew) {
		t.Errorf("6 min early: %v", err)
	}
	if err := verifierAt(t, time.Unix(vectorTimestamp+4*60, 0), vectorSecret).Verify(h, body); err != nil {
		t.Errorf("4 min late should pass: %v", err)
	}
	bad := vectorHeaders(vectorSignature)
	bad.Set("webhook-timestamp", "yesterday")
	if err := verifierAt(t, time.Unix(vectorTimestamp, 0), vectorSecret).Verify(bad, body); !errors.Is(err, ErrWebhookInvalidTimestamp) {
		t.Errorf("non-numeric timestamp: %v", err)
	}
	for _, missing := range []string{"webhook-id", "webhook-timestamp", "webhook-signature"} {
		h := vectorHeaders(vectorSignature)
		h.Del(missing)
		if err := verifierAt(t, time.Unix(vectorTimestamp, 0), vectorSecret).Verify(h, body); !errors.Is(err, ErrWebhookMissingHeaders) {
			t.Errorf("missing %s: %v", missing, err)
		}
	}
}

func TestWebhookSecretRotation(t *testing.T) {
	const newSecret = "whsec_" + "bmV3LXNlY3JldC1rZXktZm9yLXRlc3RzLTMy" // "new-secret-key-for-tests-32", fake
	at := time.Unix(vectorTimestamp, 0)
	newSig, err := SignWebhook(newSecret, vectorID, at, []byte(vectorBody))
	if err != nil {
		t.Fatal(err)
	}
	// The sender signs with both secrets during the overlap; a receiver that knows only one still verifies.
	both := vectorSignature + " " + newSig
	for name, v := range map[string]*WebhookVerifier{
		"old only": verifierAt(t, at, vectorSecret),
		"new only": verifierAt(t, at, newSecret),
		"both":     verifierAt(t, at, newSecret, vectorSecret),
	} {
		if err := v.Verify(vectorHeaders(both), []byte(vectorBody)); err != nil {
			t.Errorf("%s: %v", name, err)
		}
	}
	// A receiver that already rotated to [new, old] accepts a sender still signing with the old secret only.
	if err := verifierAt(t, at, newSecret, vectorSecret).Verify(vectorHeaders(vectorSignature), []byte(vectorBody)); err != nil {
		t.Errorf("rotated receiver, old signature: %v", err)
	}
	// Garbage around a valid signature does not matter; garbage alone fails.
	if err := verifierAt(t, at, vectorSecret).Verify(vectorHeaders("v1,!!! "+vectorSignature+" junk"), []byte(vectorBody)); err != nil {
		t.Errorf("valid signature among garbage: %v", err)
	}
	if _, err := NewWebhookVerifier([]string{"whsec_not-base64!"}); !errors.Is(err, ErrWebhookInvalidSecret) {
		t.Errorf("invalid secret: %v", err)
	}
	if _, err := NewWebhookVerifier(nil); !errors.Is(err, ErrWebhookInvalidSecret) {
		t.Errorf("no secret: %v", err)
	}
}

func TestWebhookHandlerStatusCodes(t *testing.T) {
	now := time.Now()
	const secret = "whsec_" + "aGFuZGxlci10ZXN0LXNlY3JldC0xMjM0NTY=" // fake
	v, err := NewWebhookVerifier([]string{secret})
	if err != nil {
		t.Fatal(err)
	}
	event := []byte(`{"eventId":"evt_1","type":"message.received","schemaVersion":1,"cursor":"c1","data":{"messageId":"m1"}}`)
	var got *Event
	fail := false
	srv := httptest.NewServer(v.Handler(func(ctx context.Context, ev *Event) error {
		got = ev
		if fail {
			return errors.New("busy")
		}
		return nil
	}))
	defer srv.Close()
	post := func(body []byte, h http.Header) int {
		req, _ := http.NewRequest(http.MethodPost, srv.URL, bytes.NewReader(body))
		for k, vs := range h {
			req.Header[k] = vs
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		return resp.StatusCode
	}
	h, _ := WebhookHeaders(secret, "evt_1", now, event)
	if code := post(event, h); code != http.StatusNoContent || got == nil || got.EventID != "evt_1" || got.Source != SourceWebhook {
		t.Fatalf("valid delivery: %d, %+v", code, got)
	}
	tampered := append(append([]byte(nil), event[:len(event)-1]...), ' ', '}')
	if code := post(tampered, h); code != http.StatusUnauthorized {
		t.Fatalf("tampered delivery: %d", code)
	}
	garbage := []byte("not json")
	hg, _ := WebhookHeaders(secret, "msg_2", now, garbage)
	if code := post(garbage, hg); code != http.StatusBadRequest {
		t.Fatalf("signed garbage: %d", code)
	}
	got = nil
	if code := post(event, h); code != http.StatusNoContent || got != nil {
		t.Fatalf("repeated delivery: %d, handler ran: %v", code, got != nil)
	}
	fail = true
	event2 := []byte(`{"eventId":"evt_2","type":"message.received","schemaVersion":1,"cursor":"c2","data":{"messageId":"m2"}}`)
	h2, _ := WebhookHeaders(secret, "evt_2", now, event2)
	if code := post(event2, h2); code != http.StatusInternalServerError {
		t.Fatalf("handler failure: %d", code)
	}
	resp, _ := http.Get(srv.URL)
	resp.Body.Close()
	if resp.StatusCode != http.StatusMethodNotAllowed {
		t.Fatalf("GET: %d", resp.StatusCode)
	}
	big := bytes.Repeat([]byte("x"), int(defaultWebhookMaxBodyBytes)+10)
	hb, _ := WebhookHeaders(secret, "msg_3", now, big)
	if code := post(big, hb); code != http.StatusBadRequest {
		t.Fatalf("oversized body: %d", code)
	}
}

// ── Handle: eventId dedup with the feed consumer's DedupStore ───────────────────────────────

const handleSecret = "whsec_" + "aGFuZGxlci10ZXN0LXNlY3JldC0xMjM0NTY=" // fake

func handleDelivery(t *testing.T, n int, creator, id string) (http.Header, []byte) {
	t.Helper()
	eventID := fmt.Sprintf("evt_%04d", n)
	if id == "" {
		id = eventID
	}
	body, _ := json.Marshal(map[string]any{"eventId": eventID, "type": "message.received", "schemaVersion": 1,
		"creatorId": creator, "cursor": fmt.Sprintf("c%d", n), "data": map[string]any{"messageId": "m"}})
	h, err := WebhookHeaders(handleSecret, id, time.Now(), body)
	if err != nil {
		t.Fatal(err)
	}
	return h, body
}

func handleVerifier(t *testing.T, opts ...WebhookOption) *WebhookVerifier {
	t.Helper()
	v, err := NewWebhookVerifier([]string{handleSecret}, opts...)
	if err != nil {
		t.Fatal(err)
	}
	return v
}

func TestWebhookStatusesEqualTheSharedFixture(t *testing.T) {
	f := loadWebhookFixture(t)
	got := map[string]int{}
	for k, v := range WebhookStatuses() {
		got[string(k)] = v
	}
	if !reflect.DeepEqual(got, f.Responses) {
		t.Fatalf("WebhookStatuses = %v, fixture responses = %v", got, f.Responses)
	}
	for _, v := range append(append([]webhookVector{}, f.Verification...), f.Payload...) {
		if v.Expect == "ok" && v.EventID == "" {
			continue // a verification-only vector: its body is not an envelope
		}
		t.Run("answers: "+v.Name, func(t *testing.T) {
			verifier, err := NewWebhookVerifier(v.Secrets, WithWebhookClock(func() time.Time { return time.Unix(v.Now, 0) }))
			outcome := "handled"
			if v.Expect != "ok" {
				outcome = v.Expect
			}
			if err != nil { // Go refuses an unusable secret when the verifier is built
				if string(WebhookFailureReason(err)) != outcome || WebhookResponseStatus(WebhookFailureReason(err)) != f.Responses[outcome] {
					t.Fatalf("construction error %v, want %s", err, outcome)
				}
				return
			}
			ran := 0
			res := verifier.Handle(context.Background(), fixtureHeaders(v), []byte(v.Body), func(context.Context, *Event) error { ran++; return nil })
			if string(res.Outcome) != outcome || res.Status != f.Responses[outcome] {
				t.Fatalf("outcome %s/%d, want %s/%d", res.Outcome, res.Status, outcome, f.Responses[outcome])
			}
			if (outcome == "handled") != (ran == 1) || (outcome == "handled" && res.EventID != v.EventID) {
				t.Fatalf("ran %d, eventId %q", ran, res.EventID)
			}
		})
	}
}

func TestWebhookHandleDeduplicatesRetriesAndRecordsOnlyAfterSuccess(t *testing.T) {
	v := handleVerifier(t)
	ctx := context.Background()
	var handled []string
	fail := true
	handle := func(_ context.Context, ev *Event) error {
		handled = append(handled, ev.EventID)
		if fail {
			return errors.New("downstream busy")
		}
		return nil
	}
	h, body := handleDelivery(t, 1, "creator_a", "")
	if r := v.Handle(ctx, h, body, handle); r.Outcome != WebhookHandlerFailed || r.Status != 500 || r.Err == nil {
		t.Fatalf("failing handler: %+v", r)
	}
	fail = false
	if r := v.Handle(ctx, h, body, handle); r.Outcome != WebhookHandled || r.Status != 204 || r.EventID != "evt_0001" {
		t.Fatalf("retry: %+v", r)
	}
	if r := v.Handle(ctx, h, body, handle); r.Outcome != WebhookDuplicate || r.Status != 204 {
		t.Fatalf("replay: %+v", r)
	}
	if strings.Join(handled, ",") != "evt_0001,evt_0001" {
		t.Fatalf("handled = %v", handled)
	}
}

func TestWebhookHandleSharesTheFeedConsumersDedupStore(t *testing.T) {
	shared := NewMemoryDedupStore(0)
	ctx := context.Background()
	_ = shared.Mark(ctx, "evt_0003", time.Hour) // what the feed consumer records after its handler succeeded
	v := handleVerifier(t, WithWebhookDedup(shared, time.Hour))
	ran := 0
	handle := func(context.Context, *Event) error { ran++; return nil }
	h3, b3 := handleDelivery(t, 3, "creator_a", "")
	h4, b4 := handleDelivery(t, 4, "creator_b", "")
	if r := v.Handle(ctx, h3, b3, handle); r.Outcome != WebhookDuplicate {
		t.Fatalf("seen by the feed: %+v", r)
	}
	if r := v.Handle(ctx, h4, b4, handle); r.Outcome != WebhookHandled {
		t.Fatalf("new: %+v", r)
	}
	if seen, _ := shared.Seen(ctx, "evt_0004"); !seen || ran != 1 {
		t.Fatalf("shared store not marked (%v) or ran %d", seen, ran)
	}
}

func TestWebhookHandleRunsTwoDeliveriesOfOneEventOneAfterTheOther(t *testing.T) {
	v := handleVerifier(t)
	h, body := handleDelivery(t, 5, "creator_a", "")
	gate, entered := make(chan struct{}), make(chan struct{}, 2)
	var mu sync.Mutex
	ran := 0
	handle := func(context.Context, *Event) error {
		mu.Lock()
		ran++
		mu.Unlock()
		entered <- struct{}{}
		<-gate
		return nil
	}
	results := make(chan WebhookOutcome, 2)
	for i := 0; i < 2; i++ {
		go func() { results <- v.Handle(context.Background(), h, body, handle).Outcome }()
	}
	<-entered
	time.Sleep(50 * time.Millisecond) // the second delivery arrives while the first is still in the handler
	close(gate)
	got := []string{string(<-results), string(<-results)}
	sort.Strings(got)
	if strings.Join(got, ",") != "duplicate,handled" || ran != 1 {
		t.Fatalf("outcomes %v, ran %d", got, ran)
	}
}

type brokenDedupStore struct{}

func (brokenDedupStore) Seen(context.Context, string) (bool, error) {
	return false, errors.New("store down")
}
func (brokenDedupStore) Mark(context.Context, string, time.Duration) error {
	return errors.New("store down")
}

func TestWebhookHandleTreatsAnUnreadableStoreAsMaybeNewAndReportsAFailedMark(t *testing.T) {
	v := handleVerifier(t, WithWebhookDedup(brokenDedupStore{}, 0))
	h, body := handleDelivery(t, 9, "creator_a", "")
	r := v.Handle(context.Background(), h, body, func(context.Context, *Event) error { return nil })
	if r.Outcome != WebhookHandled || r.Status != 204 || r.DedupErr == nil {
		t.Fatalf("%+v", r)
	}
}

func TestWebhookHandleRefusesABodyWhoseEventIDIsNotTheWebhookID(t *testing.T) {
	v := handleVerifier(t)
	h, body := handleDelivery(t, 10, "creator_a", "evt_other")
	ran := false
	r := v.Handle(context.Background(), h, body, func(context.Context, *Event) error { ran = true; return nil })
	if r.Outcome != "invalid_payload" || r.Status != 400 || r.EventID != "" || ran || !errors.Is(r.Err, ErrWebhookInvalidPayload) {
		t.Fatalf("%+v ran=%v", r, ran)
	}
}

func TestWebhookOneEndpointCarriesEveryCreator(t *testing.T) {
	v := handleVerifier(t)
	var seen []string
	handle := func(_ context.Context, ev *Event) error { seen = append(seen, ev.EventID+"@"+ev.CreatorID); return nil }
	for i, creator := range []string{"creator_a", "creator_b", "creator_a"} {
		h, body := handleDelivery(t, 6+i, creator, "")
		v.Handle(context.Background(), h, body, handle)
	}
	if strings.Join(seen, ",") != "evt_0006@creator_a,evt_0007@creator_b,evt_0008@creator_a" {
		t.Fatalf("seen = %v", seen)
	}
}

func TestWebhookDedupSurvivesAnApplicationRestartWithTheFileStore(t *testing.T) {
	// The examples (webhook-nethttp, webhook-gin) wire exactly this: OpenFileDedupStore under a state directory.
	path := filepath.Join(t.TempDir(), "dedup.log")
	ctx := context.Background()
	ran := 0
	handle := func(context.Context, *Event) error { ran++; return nil }
	h1, b1 := handleDelivery(t, 41, "creator_a", "")

	store, err := OpenFileDedupStore(path)
	if err != nil {
		t.Fatal(err)
	}
	before := handleVerifier(t, WithWebhookDedup(store, time.Hour))
	if r := before.Handle(ctx, h1, b1, handle); r.Outcome != WebhookHandled || r.Status/100 != 2 {
		t.Fatalf("first delivery: %+v", r)
	}
	if err := store.Close(); err != nil { // the process stops
		t.Fatal(err)
	}

	reopened, err := OpenFileDedupStore(path) // a new process, a new verifier, the same file
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	after := handleVerifier(t, WithWebhookDedup(reopened, time.Hour))
	h1again, b1again := handleDelivery(t, 41, "creator_a", "") // the platform's retry: same webhook-id, new signature time
	if r := after.Handle(ctx, h1again, b1again, handle); r.Outcome != WebhookDuplicate || r.Status/100 != 2 {
		t.Fatalf("redelivery after the restart: %+v (must be acknowledged, not handled again)", r)
	}
	h2, b2 := handleDelivery(t, 42, "creator_a", "")
	if r := after.Handle(ctx, h2, b2, handle); r.Outcome != WebhookHandled {
		t.Fatalf("a new event after the restart: %+v", r)
	}
	if ran != 2 {
		t.Fatalf("handler ran %d times, want 2", ran)
	}
}

// WithWebhookClock is the PUBLIC clock option (the shared vectors replay through it in every SDK); without it, and
// with a nil clock, the verifier measures against time.Now — a recorded delivery is too old there.
func TestWithWebhookClockReplaysAndDefaultsToTheRealClock(t *testing.T) {
	body := []byte(vectorBody)
	if err := verifierAt(t, time.Unix(vectorTimestamp, 0), vectorSecret).Verify(vectorHeaders(vectorSignature), body); err != nil {
		t.Fatalf("replayed at its own time: %v", err)
	}
	for name, opts := range map[string][]WebhookOption{"no clock": nil, "nil clock": {WithWebhookClock(nil)}} {
		v, err := NewWebhookVerifier([]string{vectorSecret}, opts...)
		if err != nil {
			t.Fatal(err)
		}
		if err := v.Verify(vectorHeaders(vectorSignature), body); !errors.Is(err, ErrWebhookTimestampTooOld) {
			t.Errorf("%s: a recorded delivery verified against the real clock: %v", name, err)
		}
	}
}
