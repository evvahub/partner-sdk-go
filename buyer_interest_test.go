package evvapartner

// Buyer interest and first contact: the listing walks nextCursor (short and empty pages included) with its window and
// signal, the detail read, the first-contact refusals typed and never retried, the sandbox simulation, and the
// buyer.interest event's typed data.

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"slices"
	"sync"
	"testing"
	"time"

	"go.evvahub.com/partner/model"
)

const testBuyerRef = "buyer_3Jq9xW0bT6vLkP2sRz8nYA"

func interestSummary(buyerRef string, contact map[string]any) map[string]any {
	return map[string]any{"buyerRef": buyerRef, "fanRef": nil, "firstSeenAt": "2026-12-16T09:00:00.000Z",
		"lastSeenAt": "2026-12-21T14:00:00.000Z",
		"signals":    map[string]any{"content_liked": map[string]any{"count": 3, "lastAt": "2026-12-21T14:00:00.000Z"}},
		"isFollower": true, "isSubscriber": false, "conversationId": nil, "contact": contact}
}

func TestBuyerInterestListWalksEveryPageWithItsWindowAndSignal(t *testing.T) {
	m := newMockAPI(t)
	eligible := map[string]any{"eligible": true, "reason": nil}
	seen := pageServer(m, "/partner/v1/accounts/cr1/buyer-interest", "cursor", map[string]map[string]any{
		"": {"items": []any{interestSummary(testBuyerRef, eligible),
			interestSummary("buyer_AAAAAAAAAAAAAAAAAAAAAA", map[string]any{"eligible": false, "reason": "MUTED"})}, "nextCursor": "c2"},
		// A page can be empty while nextCursor is not null: the walk goes on.
		"c2": {"items": []any{}, "nextCursor": "c3"},
		"c3": {"items": []any{interestSummary("buyer_BBBBBBBBBBBBBBBBBBBBBB", eligible)}, "nextCursor": nil},
	})
	c, _ := m.newTestClient(t, nil)
	ctx := ctxTimeout(t, 5*time.Second)
	opts := &BuyerInterestListOptions{ListOptions: ListOptions{Limit: 2}, Since: "2026-12-15", Signal: BuyerInterestSignalContentLiked}
	var got []BuyerInterestSummary
	for item, err := range c.BuyerInterest.List("cr1", opts).All(ctx) {
		if err != nil {
			t.Fatal(err)
		}
		got = append(got, item)
	}
	if len(got) != 3 || *got[0].BuyerRef != testBuyerRef || *got[2].BuyerRef != "buyer_BBBBBBBBBBBBBBBBBBBBBB" {
		t.Fatalf("items = %+v", got)
	}
	first := got[0]
	liked, ok := first.Signals[string(BuyerInterestSignalContentLiked)]
	if !ok || liked.Count != 3 || !liked.LastAt.Equal(time.Date(2026, 12, 21, 14, 0, 0, 0, time.UTC)) || first.FanRef != nil ||
		!first.IsFollower || first.IsSubscriber || first.ConversationID != nil || !first.Contact.Eligible || first.Contact.Reason != nil {
		t.Fatalf("summary = %+v", first)
	}
	if r := got[1].Contact.Reason; got[1].Contact.Eligible || r == nil || *r != BuyerContactRefusalMuted {
		t.Fatalf("contact = %+v", got[1].Contact)
	}
	want := []string{"limit=2&signal=content_liked&since=2026-12-15", "cursor=c2&limit=2&signal=content_liked&since=2026-12-15",
		"cursor=c3&limit=2&signal=content_liked&since=2026-12-15"}
	if q := seen(); !slices.Equal(q, want) {
		t.Fatalf("requests = %q", q)
	}
	// No options: the server's window and page size; a walk resumes from the cursor it is given.
	p := c.BuyerInterest.List("cr1", &BuyerInterestListOptions{ListOptions: ListOptions{Cursor: "c3"}})
	if p.Cursor() != "c3" {
		t.Fatalf("Cursor() = %q", p.Cursor())
	}
	if items, err := p.Collect(ctx, 0); err != nil || len(items) != 1 {
		t.Fatalf("resumed = %v, %v", items, err)
	}
	if items, err := c.BuyerInterest.List("cr1", nil).Collect(ctx, 1); err != nil || len(items) != 1 {
		t.Fatalf("default = %v, %v", items, err)
	}
	if q := seen(); q[len(q)-2] != "cursor=c3" || q[len(q)-1] != "" {
		t.Fatalf("requests = %q", q)
	}
	// An empty creator id is refused before anything is sent.
	if _, err := c.BuyerInterest.List("", nil).Collect(ctx, 0); err == nil {
		t.Fatal("an empty creatorId was sent")
	}
}

func TestBuyerInterestGetReadsTheSummaryAndTheDays(t *testing.T) {
	m := newMockAPI(t)
	var mu sync.Mutex
	var queries []string
	m.handle("GET", "/partner/v1/accounts/cr1/buyers/"+testBuyerRef+"/interest", func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		queries = append(queries, r.URL.RawQuery)
		mu.Unlock()
		writeJSON(w, 200, map[string]any{"interest": interestSummary(testBuyerRef, map[string]any{"eligible": true, "reason": nil}),
			"days": []any{
				map[string]any{"day": "2026-12-21", "signal": "content_liked", "count": 2, "lastAt": "2026-12-21T14:00:00.000Z"},
				map[string]any{"day": "2026-12-20", "signal": "profile_viewed", "count": 1, "lastAt": "2026-12-20T08:00:00.000Z"},
			}})
	})
	m.handle("GET", "/partner/v1/accounts/cr1/buyers/buyer_unknown/interest", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, 404, map[string]any{"code": "NOT_FOUND", "error": "Buyer not found"})
	})
	c, _ := m.newTestClient(t, nil)
	ctx := ctxTimeout(t, 5*time.Second)
	d, err := c.BuyerInterest.Get(ctx, "cr1", testBuyerRef, &model.GetBuyerInterestParams{Since: "2026-12-01T00:00:00Z"})
	if err != nil || *d.Interest.BuyerRef != testBuyerRef || len(d.Days) != 2 || d.Days[0].Day != "2026-12-21" ||
		d.Days[0].Signal != BuyerInterestSignalContentLiked || d.Days[0].Count != 2 || d.Days[1].Signal != BuyerInterestSignalProfileViewed {
		t.Fatalf("detail = %+v, %v", d, err)
	}
	if _, err := c.BuyerInterest.Get(ctx, "cr1", testBuyerRef, nil); err != nil {
		t.Fatal(err)
	}
	mu.Lock()
	if want := []string{"since=2026-12-01T00%3A00%3A00Z", ""}; !slices.Equal(queries, want) {
		t.Fatalf("queries = %q", queries)
	}
	mu.Unlock()
	var notFound *NotFoundError
	if _, err := c.BuyerInterest.Get(ctx, "cr1", "buyer_unknown", nil); !errors.As(err, &notFound) {
		t.Fatalf("err = %T %v", err, err)
	}
}

func TestOpenBuyerConversationIsSentOnceAndItsRefusalsAreTyped(t *testing.T) {
	path := "/partner/v1/accounts/cr1/buyers/" + testBuyerRef + "/conversation"
	for _, tc := range []struct {
		name   string
		status int
		header map[string]string
		body   map[string]any
		check  func(t *testing.T, out *BuyerConversationOpened, err error)
	}{
		{"opened", 200, nil, map[string]any{"conversationId": "cv9", "opened": true, "coldContact": true},
			func(t *testing.T, out *BuyerConversationOpened, err error) {
				if err != nil || out.ConversationID != "cv9" || !out.Opened || !out.ColdContact {
					t.Fatalf("out = %+v, %v", out, err)
				}
			}},
		{"existing", 200, nil, map[string]any{"conversationId": "cv1", "opened": false, "coldContact": false},
			func(t *testing.T, out *BuyerConversationOpened, err error) {
				if err != nil || out.ConversationID != "cv1" || out.Opened || out.ColdContact {
					t.Fatalf("out = %+v, %v", out, err)
				}
			}},
		{"not contactable", 409, nil, map[string]any{"code": "BUYER_NOT_CONTACTABLE", "error": "This buyer cannot be contacted first",
			"details": map[string]any{"reason": "PROMOTIONAL_OPT_OUT"}, "requestId": "rq409"},
			func(t *testing.T, _ *BuyerConversationOpened, err error) {
				// The cross-SDK error kind stays Conflict; the reason is typed.
				var conflict *ConflictError
				reason, refused := ContactRefusal(err)
				if !refused || reason != BuyerContactRefusalPromotionalOptOut || !errors.As(err, &conflict) || fmt.Sprintf("%T", err) != "*evvapartner.ConflictError" ||
					conflict.Code != CodeBuyerNotContactable || conflict.RequestID != "rq409" || Retryable(err) || IsLeaseRefusal(err) || IsColdContactLimit(err) {
					t.Fatalf("err = %T %v (reason %q, %v)", err, err, reason, refused)
				}
			}},
		{"cold contact limit", 429, map[string]string{"Retry-After": "4320"}, map[string]any{"code": "COLD_CONTACT_LIMIT_REACHED",
			"error": "The daily limit of first contacts is reached", "details": map[string]any{"retryAfterSec": 4320}},
			func(t *testing.T, _ *BuyerConversationOpened, err error) {
				// The cross-SDK error kind stays RateLimited; IsColdContactLimit names the limit.
				var limited *RateLimitedError
				if !IsColdContactLimit(err) || !errors.As(err, &limited) || fmt.Sprintf("%T", err) != "*evvapartner.RateLimitedError" || limited.RetryAfter != 4320*time.Second ||
					limited.RetryAfterSec() != 4320 || limited.Code != CodeColdContactLimitReached || !Retryable(err) {
					t.Fatalf("err = %T %v", err, err)
				}
				if _, refused := ContactRefusal(err); refused {
					t.Fatal("a rate limit is no contact refusal")
				}
			}},
		{"request rate limit", 429, map[string]string{"Retry-After": "1"}, map[string]any{"code": "RATE_LIMIT_EXCEEDED", "error": "Rate limit exceeded"},
			func(t *testing.T, _ *BuyerConversationOpened, err error) {
				var limited *RateLimitedError
				if IsColdContactLimit(err) || !errors.As(err, &limited) {
					t.Fatalf("err = %T %v", err, err)
				}
			}},
		{"unavailable", 503, map[string]string{"Retry-After": "1"}, map[string]any{"code": "SERVICE_UNAVAILABLE", "error": "busy"},
			func(t *testing.T, _ *BuyerConversationOpened, err error) {
				var server *ServerError
				if !errors.As(err, &server) {
					t.Fatalf("err = %T %v", err, err)
				}
			}},
		{"unknown buyer", 404, nil, map[string]any{"code": "NOT_FOUND", "error": "Buyer not found"},
			func(t *testing.T, _ *BuyerConversationOpened, err error) {
				var notFound *NotFoundError
				if !errors.As(err, &notFound) {
					t.Fatalf("err = %T %v", err, err)
				}
			}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m := newMockAPI(t)
			m.handle("POST", path, func(w http.ResponseWriter, r *http.Request) {
				for k, v := range tc.header {
					w.Header().Set(k, v)
				}
				writeJSON(w, tc.status, tc.body)
			})
			c, _ := m.newTestClient(t, nil)
			out, err := c.BuyerInterest.OpenConversation(ctxTimeout(t, 5*time.Second), "cr1", testBuyerRef, WithIdempotencyKey("offered"))
			tc.check(t, out, err)
			// openBuyerConversation declares no Idempotency-Key: one attempt, no key (even when offered), no body.
			reqs := m.recorded()
			if len(reqs) != 1 {
				t.Fatalf("attempts = %d", len(reqs))
			}
			if key := reqs[0].Header.Get(headerIdempotencyKey); key != "" || len(m.bodyOf(reqs[0])) != 0 {
				t.Fatalf("key %q, body %q", key, m.bodyOf(reqs[0]))
			}
		})
	}
	// A refusal without details names no reason; another conflict, or no error, is no refusal.
	if reason, refused := ContactRefusal(&ConflictError{&APIError{StatusCode: 409, Code: CodeBuyerNotContactable}}); !refused || reason != "" {
		t.Fatalf("bare refusal = %q, %v", reason, refused)
	}
	if _, refused := ContactRefusal(&ConflictError{&APIError{StatusCode: 409, Code: CodeLeaseHeld}}); refused {
		t.Fatal("LEASE_HELD is no contact refusal")
	}
	if _, refused := ContactRefusal(nil); refused || IsColdContactLimit(nil) {
		t.Fatal("nil is no refusal")
	}
}

func TestSimulateInterestPostsTheSignalUnderAnIdempotencyKey(t *testing.T) {
	m := newMockAPI(t)
	var mu sync.Mutex
	var bodies, keys []string
	m.handle("POST", "/partner/v1/sandbox/creators/cr1/simulate/interest", func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		mu.Lock()
		bodies = append(bodies, string(b))
		keys = append(keys, r.Header.Get(headerIdempotencyKey))
		n := len(bodies)
		mu.Unlock()
		if n == 3 {
			writeJSON(w, 404, map[string]any{"code": "CONTENT_NOT_FOUND", "error": "Not one of this sandbox creator's posts"})
			return
		}
		writeJSON(w, 201, map[string]any{"sandbox": true, "kind": "interest", "sourceEvents": []string{"engagement.reaction.changed"},
			"events": []any{map[string]any{"type": "buyer.interest", "conversationId": nil}}, "conversationId": nil, "messageId": nil})
	})
	c, _ := m.newTestClient(t, nil)
	ctx := ctxTimeout(t, 5*time.Second)
	sim, err := c.BuyerInterest.Simulate(ctx, "cr1", SimulateInterestInput{Signal: BuyerInterestSignalContentLiked, ContentID: "ct1"})
	if err != nil || !sim.Sandbox || sim.Kind != "interest" || len(sim.Events) != 1 || sim.Events[0].Type != EventBuyerInterest {
		t.Fatalf("simulation = %+v, %v", sim, err)
	}
	if _, err := c.BuyerInterest.Simulate(ctx, "cr1", SimulateInterestInput{Signal: BuyerInterestSignalCommented, ConversationID: "cv1"},
		WithIdempotencyKey("sim-2")); err != nil {
		t.Fatal(err)
	}
	_, err = c.BuyerInterest.Simulate(ctx, "cr1", SimulateInterestInput{Signal: BuyerInterestSignalContentSaved, ContentID: "nope"})
	var notFound *NotFoundError
	if !errors.As(err, &notFound) || notFound.Code != CodeContentNotFound {
		t.Fatalf("err = %T %v", err, err)
	}
	// The signal is required: refused before anything is sent.
	if _, err := c.BuyerInterest.Simulate(ctx, "cr1", SimulateInterestInput{ContentID: "ct1"}); err == nil {
		t.Fatal("a simulation without a signal was sent")
	}
	mu.Lock()
	defer mu.Unlock()
	want := []string{`{"signal":"content_liked","contentId":"ct1"}`, `{"conversationId":"cv1","signal":"commented"}`,
		`{"signal":"content_saved","contentId":"nope"}`}
	if !slices.Equal(bodies, want) {
		t.Fatalf("bodies = %q", bodies)
	}
	if keys[0] == "" || keys[1] != "sim-2" || keys[2] == "" || keys[0] == keys[2] {
		t.Fatalf("keys = %q", keys)
	}
}

func TestBuyerInterestEventDataIsTyped(t *testing.T) {
	raw := `{"eventId":"evt_1","type":"buyer.interest","schemaVersion":1,"occurredAt":"2026-12-21T14:00:00.000Z",
		"publishedAt":"2026-12-21T14:00:00.000Z","applicationId":"app1","agencyId":"ag1","creatorId":"cr1","conversationId":null,
		"cursor":"c1","data":{"signal":"content_liked","contentId":"ct1","buyerRef":"` + testBuyerRef + `"}}`
	var ev Event
	if err := json.Unmarshal([]byte(raw), &ev); err != nil {
		t.Fatal(err)
	}
	d, err := ev.TypedData()
	data, ok := d.(*BuyerInterestEventData)
	if err != nil || !ok || data.Signal != BuyerInterestSignalContentLiked || data.ContentID == nil || *data.ContentID != "ct1" ||
		data.BuyerRef == nil || *data.BuyerRef != testBuyerRef || data.Sandbox || ev.BuyerRef() != testBuyerRef || ev.ConversationID != "" {
		t.Fatalf("typed = %#v, %v", d, err)
	}
	// A profile view names no post; a sandbox event says so; a signal this SDK does not know still decodes.
	for _, tc := range []struct{ data, signal string }{
		{`{"signal":"profile_viewed","contentId":null,"buyerRef":"` + testBuyerRef + `","sandbox":true}`, "profile_viewed"},
		{`{"signal":"brand_new_signal","contentId":null,"buyerRef":null}`, "brand_new_signal"},
	} {
		ev := &Event{EventID: "evt_2", Type: EventBuyerInterest, Data: json.RawMessage(tc.data)}
		d, err := ev.TypedData()
		data := d.(*BuyerInterestEventData)
		if err != nil || string(data.Signal) != tc.signal || data.ContentID != nil {
			t.Fatalf("%s: typed = %#v, %v", tc.data, d, err)
		}
		if tc.signal == "profile_viewed" && (!data.Sandbox || ev.BuyerRef() != testBuyerRef) {
			t.Fatalf("sandbox = %#v", data)
		}
	}
	// subscriber.* and comment.* name their buyer without a conversation.
	for typ, body := range map[string]string{
		EventSubscriberStarted: `{"conversationId":null,"startedAt":"2026-12-21T14:00:00.000Z","buyerRef":"` + testBuyerRef + `"}`,
		EventCommentCreated: `{"commentId":"cm1","targetKind":"CONTENT","contentId":"ct1","authorRole":"FAN",` +
			`"createdAt":"2026-12-21T14:00:00.000Z","buyerRef":"` + testBuyerRef + `"}`,
	} {
		ev := &Event{EventID: "evt_" + typ, Type: typ, Data: json.RawMessage(body)}
		if _, err := ev.TypedData(); err != nil || ev.BuyerRef() != testBuyerRef {
			t.Fatalf("%s: buyerRef %q, %v", typ, ev.BuyerRef(), err)
		}
	}
	if fmt.Sprint(slices.Contains(eventTypes, EventBuyerInterest), slices.Contains(ApplicationScopes, BuyerInterestScope)) != "true true" {
		t.Fatal("buyer.interest or read:buyer_interest is missing from the SDK's vocabulary")
	}
}
