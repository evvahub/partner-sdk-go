package evvapartner

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"reflect"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"go.evvahub.com/partner/model"
)

func decodeBody(t *testing.T, b []byte) map[string]any {
	t.Helper()
	var out map[string]any
	if err := json.Unmarshal(b, &out); err != nil {
		t.Fatalf("request body %q: %v", b, err)
	}
	return out
}

func TestConversationsPaginateWithTheKeysetCursorAndTake(t *testing.T) {
	m := newMockAPI(t)
	pages := map[string]map[string]any{
		"":   {"items": []map[string]any{{"id": "cv1"}, {"id": "cv2"}}, "nextCursor": "p2"}, // no hasMore: more iff nextCursor
		"p2": {"items": []map[string]any{{"id": "cv3"}}, "nextCursor": "p3", "hasMore": true},
		"p3": {"items": []map[string]any{{"id": "cv4"}}, "nextCursor": ""},
	}
	m.handle("GET", "/partner/v1/accounts/cr%2F1/conversations", func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		if q.Get("take") != "2" || q.Get("sort") != "unanswered" {
			writeJSON(w, 400, map[string]any{"code": "BAD", "error": r.URL.RawQuery})
			return
		}
		writeJSON(w, 200, pages[q.Get("cursor")])
	})
	c, _ := m.newTestClient(t, nil)
	ctx := ctxTimeout(t, 5*time.Second)
	pager := c.Conversations.List("cr/1", &ConversationListOptions{ListOptions: ListOptions{Limit: 2}, Sort: "unanswered"})
	var ids []string
	for conv, err := range pager.All(ctx) {
		if err != nil {
			t.Fatalf("All: %v", err)
		}
		ids = append(ids, conv.ID)
	}
	if strings.Join(ids, ",") != "cv1,cv2,cv3,cv4" {
		t.Fatalf("ids = %v", ids)
	}
	if _, err := pager.Next(ctx); !errors.Is(err, Done) {
		t.Fatalf("Next after the end = %v, want Done", err)
	}
	// Resuming from a saved cursor.
	resumed, err := c.Conversations.List("cr/1", &ConversationListOptions{ListOptions: ListOptions{Limit: 2, Cursor: "p3"}, Sort: "unanswered"}).Collect(ctx, 0)
	if err != nil || len(resumed) != 1 || resumed[0].ID != "cv4" {
		t.Fatalf("resumed = %v, %v", resumed, err)
	}
	// Early break stops fetching.
	n := 0
	for range c.Conversations.List("cr/1", &ConversationListOptions{ListOptions: ListOptions{Limit: 2}, Sort: "unanswered"}).All(ctx) {
		n++
		break
	}
	if n != 1 {
		t.Fatalf("break did not stop iteration")
	}
}

func TestPagerRefusesACursorThatDoesNotAdvance(t *testing.T) {
	m := newMockAPI(t)
	m.handle("GET", "/partner/v1/accounts/cr1/conversations", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, 200, map[string]any{"items": []map[string]any{{"id": "a"}}, "nextCursor": "same", "hasMore": true})
	})
	c, _ := m.newTestClient(t, nil)
	_, err := c.Conversations.List("cr1", &ConversationListOptions{ListOptions: ListOptions{Cursor: "same"}}).Collect(ctxTimeout(t, 5*time.Second), 0)
	if err == nil || !strings.Contains(err.Error(), "did not advance") {
		t.Fatalf("err = %v", err)
	}
}

func TestMessagesPageBackwardsWithBeforeAndTake(t *testing.T) {
	m := newMockAPI(t)
	var seen []string
	var mu sync.Mutex
	m.handle("GET", "/partner/v1/accounts/cr1/conversations/cv1/messages", func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		seen = append(seen, r.URL.RawQuery)
		mu.Unlock()
		writeJSON(w, 200, map[string]any{"messages": []map[string]any{{"id": "m1", "senderRole": "USER", "body": "hey", "createdAt": "2026-12-01T10:00:00.000Z"}}, "hasMore": false})
	})
	c, _ := m.newTestClient(t, nil)
	ctx := ctxTimeout(t, 5*time.Second)
	msgs, err := c.Messages.List("cr1", "cv1", &MessageListOptions{Before: "b1", Limit: 10}).Collect(ctx, 0)
	if err != nil || len(msgs) != 1 || msgs[0].Body == nil || *msgs[0].Body != "hey" || msgs[0].CreatedAt.IsZero() {
		t.Fatalf("msgs = %+v, %v", msgs, err)
	}
	if _, err := c.Messages.List("cr1", "cv1", nil).Collect(ctx, 0); err != nil {
		t.Fatal(err)
	}
	if seen[0] != "before=b1&take=10" || seen[1] != "" { // the public listMessages: take and before only
		t.Fatalf("queries = %v", seen)
	}
}

func TestSendDefaultsToAIAuthorshipAndCarriesConditions(t *testing.T) {
	m := newMockAPI(t)
	m.handle("POST", "/partner/v1/accounts/cr1/conversations/cv1/messages", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, 201, map[string]any{"message": map[string]any{"id": "m9", "body": "hi", "authorship": "AI_AUTOMATED", "receipt": "sent"}})
	})
	c, _ := m.newTestClient(t, nil)
	ctx := ctxTimeout(t, 5*time.Second)
	if msg, err := c.Messages.SendText(ctx, "cr1", "cv1", "hi"); err != nil || MessageStatusWord(msg.Receipt, msg.Paid) != ReceiptSent {
		t.Fatalf("send = %+v, %v", msg, err)
	}
	if _, err := c.Messages.Send(ctx, "cr1", "cv1", SendMessageInput{Body: "x", Attachments: []string{"ma1"},
		Authorship: AuthorshipHumanAuthored, OperatorRef: "crm-op-17", ExpectedLastMessageID: "m8", FencingToken: "42"}); err != nil {
		t.Fatal(err)
	}
	if _, err := c.Messages.SendAsOperator(ctx, "cr1", "cv1", "crm-op-18", "hello from a person"); err != nil {
		t.Fatal(err)
	}
	reqs := m.recorded()
	b1 := decodeBody(t, m.bodyOf(reqs[0]))
	if b1["body"] != "hi" || b1["authorship"] != AuthorshipAIAutomated {
		t.Fatalf("body 1 = %v", b1)
	}
	for _, absent := range []string{"expectedLastMessageId", "operatorRef", "fencingToken", "viewOnce", "replyToMessageRef"} {
		if _, has := b1[absent]; has {
			t.Fatalf("empty %s should be omitted: %v", absent, b1)
		}
	}
	raw2 := string(m.bodyOf(reqs[1]))
	b2 := decodeBody(t, m.bodyOf(reqs[1]))
	if b2["authorship"] != AuthorshipHumanAuthored || b2["operatorRef"] != "crm-op-17" || b2["expectedLastMessageId"] != "m8" ||
		!strings.Contains(raw2, `"fencingToken":"42"`) {
		t.Fatalf("body 2 = %s", raw2)
	}
	if b3 := decodeBody(t, m.bodyOf(reqs[2])); b3["authorship"] != AuthorshipHumanAuthored || b3["operatorRef"] != "crm-op-18" {
		t.Fatalf("body 3 = %v", b3)
	}
	// The declaration rule is checked before anything is sent: an operator authorship without its operator, an
	// automated one with an operator, an operatorRef that is not 1..64 printable characters.
	for name, in := range map[string]SendMessageInput{
		"operator without ref":  {Body: "x", Authorship: AuthorshipAIDraftedHumanSent},
		"automated with ref":    {Body: "x", OperatorRef: "op"},
		"ref with spaces":       {Body: "x", Authorship: AuthorshipHumanAuthored, OperatorRef: " op "},
		"ref too long":          {Body: "x", Authorship: AuthorshipHumanAuthored, OperatorRef: strings.Repeat("o", 65)},
		"ref control character": {Body: "x", Authorship: AuthorshipHumanAuthored, OperatorRef: "op\n1"},
		"not declarable":        {Body: "x", Authorship: AuthorshipAIGeneratedApproved},
	} {
		if _, err := c.Messages.Send(ctx, "cr1", "cv1", in); err == nil {
			t.Fatalf("%s was accepted", name)
		}
	}
	if len(m.recorded()) != 3 {
		t.Fatalf("a refused declaration reached the server: %d requests", len(m.recorded()))
	}
	if _, err := c.Messages.Send(ctx, "cr1", "cv1", SendMessageInput{}); err == nil {
		t.Fatal("an empty message was accepted")
	}
	if _, err := c.Messages.SendText(ctx, "", "cv1", "hi"); err == nil {
		t.Fatal("an empty creator id was accepted")
	}
}

func TestPaidMessageUsesTheMoneyShapeOfTheCreatorRoute(t *testing.T) {
	m := newMockAPI(t)
	m.handle("POST", "/partner/v1/accounts/cr1/conversations/cv1/paid-messages", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, 201, map[string]any{"messageRef": "pm1", "authorship": "AI_AUTOMATED",
			"paid":  map[string]any{"priceMinor": "1500", "currency": "USD", "blurPreview": true, "unlocked": false},
			"quote": map[string]any{"price": map[string]any{"minor": "1500", "currency": "USD"}, "alreadySold": []string{}, "economics": nil}})
	})
	c, _ := m.newTestClient(t, nil)
	ctx := ctxTimeout(t, 5*time.Second)
	msg, err := c.PaidMessages.Send(ctx, "cr1", "cv1", PaidMessageInput{
		Body: "unlock me", Price: MinorUnits(1500, "USD"),
		Attachments: []PaidAttachment{{MediaAssetID: "ma1"}, {MediaAssetID: "ma2", FreeSample: true, Caption: "preview"}},
		BlurPreview: true,
	})
	if err != nil || msg.MessageRef != "pm1" || msg.Paid.PriceMinor != "1500" || msg.Quote.Price.Minor != "1500" {
		t.Fatalf("msg = %+v, err = %v", msg, err)
	}
	raw := string(m.bodyOf(m.recorded()[0]))
	for _, want := range []string{`"price":{"minor":"1500","currency":"USD"}`, `"mediaAssetId":"ma2","caption":"preview","freeSample":true`, `"blurPreview":true`} {
		if !strings.Contains(raw, want) {
			t.Fatalf("body %s lacks %s", raw, want)
		}
	}
	// openapi SendPaidMessageRequest (additionalProperties false): no authorship; the conditional / fencing fields only
	// when set.
	for _, absent := range []string{"authorship", "operatorRef", "expectedLastMessageId", "fencingToken", "automationRunId"} {
		if strings.Contains(raw, absent) {
			t.Fatalf("body %s carries %s", raw, absent)
		}
	}
	if _, err := c.PaidMessages.Send(ctx, "cr1", "cv1", PaidMessageInput{Price: MinorUnits(1, "USD")}); err == nil {
		t.Fatal("a paid message without attachments was accepted")
	}
	if _, err := c.PaidMessages.Send(ctx, "cr1", "cv1", PaidMessageInput{Attachments: []PaidAttachment{{MediaAssetID: "a"}}}); err == nil {
		t.Fatal("a paid message without a price was accepted")
	}
}

// uploadFixture wires create-session, storage PUT and finalize routes and records what the storage received.
type uploadFixture struct {
	mu          sync.Mutex
	stored      []byte
	storageAuth []string
	puts        int
	failFirst   bool
	created     map[string]any
}

func newUploadFixture(t *testing.T, m *mockAPI) *uploadFixture {
	f := &uploadFixture{}
	m.handle("POST", "/partner/v1/accounts/cr1/media/uploads", func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		var req map[string]any
		_ = json.Unmarshal(body, &req)
		f.mu.Lock()
		f.created = req
		f.mu.Unlock()
		writeJSON(w, 201, map[string]any{
			"uploadSession": map[string]any{"id": "us1", "expiresAt": "2026-12-01T11:00:00.000Z"},
			"upload":        map[string]any{"method": "PUT", "url": m.srv.URL + "/storage/us1", "headers": map[string]string{"Content-Type": "image/jpeg", "Authorization": "smuggled"}, "expiresInSec": 900},
		})
	})
	m.handleRaw("/storage/us1", func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		f.mu.Lock()
		defer f.mu.Unlock()
		f.puts++
		f.storageAuth = append(f.storageAuth, r.Header.Get("Authorization"))
		if r.Method != "PUT" || r.ContentLength != int64(len(b)) || r.Header.Get("Content-Type") != "image/jpeg" {
			w.WriteHeader(400)
			return
		}
		if f.failFirst && f.puts == 1 {
			w.WriteHeader(503)
			return
		}
		f.stored = b
		w.WriteHeader(200)
	})
	m.handle("POST", "/partner/v1/accounts/cr1/media/uploads/us1/finalize", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, 201, map[string]any{"asset": map[string]any{"id": "ma1", "kind": "image", "mimeType": "image/jpeg", "sizeBytes": 3, "status": "PROCESSING"}, "replayed": false})
	})
	return f
}

func TestUploadStreamsHashesAndFinalizesWithoutLeakingTheBearer(t *testing.T) {
	payload := bytes.Repeat([]byte("evva-media-"), 50_000) // ~550 KB
	sum := sha256.Sum256(payload)
	for name, body := range map[string]func() io.Reader{
		"seekable": func() io.Reader { return bytes.NewReader(payload) },
		"one-shot": func() io.Reader {
			return io.MultiReader(bytes.NewReader(payload[:1000]), bytes.NewReader(payload[1000:]))
		},
		"known-sha256": func() io.Reader { return io.MultiReader(bytes.NewReader(payload)) },
	} {
		t.Run(name, func(t *testing.T) {
			m := newMockAPI(t)
			f := newUploadFixture(t, m)
			c, _ := m.newTestClient(t, nil)
			in := UploadInput{Kind: "image", MimeType: "image/jpeg", Size: int64(len(payload)), Body: body()}
			if name == "known-sha256" {
				in.SHA256 = hex.EncodeToString(sum[:])
			}
			asset, err := c.Media.Upload(ctxTimeout(t, 10*time.Second), "cr1", in)
			if err != nil || asset.ID != "ma1" {
				t.Fatalf("asset = %+v, err = %v", asset, err)
			}
			f.mu.Lock()
			defer f.mu.Unlock()
			if !bytes.Equal(f.stored, payload) {
				t.Fatalf("storage received %d bytes, want %d", len(f.stored), len(payload))
			}
			if f.created["sha256"] != hex.EncodeToString(sum[:]) || f.created["sizeBytes"] != float64(len(payload)) || f.created["library"] != "public" ||
				f.created["supportsResumable"] != true {
				t.Fatalf("create request = %v", f.created)
			}
			for _, a := range f.storageAuth {
				if a != "" {
					t.Fatalf("storage PUT carried an Authorization header %q", a)
				}
			}
		})
	}
}

func TestUploadRetriesARewindableBodyAndRefusesASizeMismatch(t *testing.T) {
	m := newMockAPI(t)
	f := newUploadFixture(t, m)
	f.failFirst = true
	c, _ := m.newTestClient(t, nil)
	payload := []byte("abc")
	if _, err := c.Media.Upload(ctxTimeout(t, 5*time.Second), "cr1", UploadInput{Kind: "image", MimeType: "image/jpeg", Size: 3, Body: bytes.NewReader(payload)}); err != nil {
		t.Fatal(err)
	}
	if f.puts != 2 || !bytes.Equal(f.stored, payload) {
		t.Fatalf("puts=%d stored=%q", f.puts, f.stored)
	}
	if _, err := c.Media.Upload(ctxTimeout(t, 5*time.Second), "cr1", UploadInput{Kind: "image", MimeType: "image/jpeg", Size: 10, Body: bytes.NewReader(payload)}); err == nil {
		t.Fatal("a size mismatch was accepted")
	}
}

func TestFetchGrantIsRedeemedAtTheAPIWithTheSameCredential(t *testing.T) {
	m := newMockAPI(t)
	var grantBody map[string]any
	m.handle("POST", "/partner/v1/accounts/cr1/media/assets/ma1/fetch-grant", func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		_ = json.Unmarshal(b, &grantBody)
		writeJSON(w, 201, map[string]any{"mediaAssetId": "ma1", "role": "full", "mimeType": "image/jpeg", "sizeBytes": 5,
			"url": "/partner/v1/accounts/cr1/media/assets/ma1/bytes?grant=g.1-x", "expiresAt": "2026-12-01T10:05:00.000Z"})
	})
	var grant, accept string
	m.handle("GET", "/partner/v1/accounts/cr1/media/assets/ma1/bytes", func(w http.ResponseWriter, r *http.Request) {
		grant, accept = r.URL.Query().Get("grant"), r.Header.Get("Accept")
		w.Header().Set("Content-Type", "application/octet-stream")
		_, _ = w.Write([]byte("bytes"))
	})
	c, _ := m.newTestClient(t, nil)
	ctx := ctxTimeout(t, 5*time.Second)
	rc, err := c.Media.Download(ctx, "cr1", "ma1", "full")
	if err != nil {
		t.Fatal(err)
	}
	b, _ := io.ReadAll(rc)
	_ = rc.Close()
	if string(b) != "bytes" || grant != "g.1-x" || accept != "*/*" || grantBody["role"] != "full" {
		t.Fatalf("body=%q grant=%q accept=%q role=%v", b, grant, accept, grantBody)
	}
	// The mock answers 401 to a request without the issued bearer: the redeem carried it.
	if _, err := c.Media.Download(ctx, "cr1", "ma1", ""); err == nil {
		t.Fatal("a grant without a role was requested")
	}
	// A grant URL on another origin would carry the bearer to a third party: refused.
	m.handle("POST", "/partner/v1/accounts/cr1/media/assets/ma2/fetch-grant", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, 201, map[string]any{"url": "https://elsewhere.example/bytes?grant=x", "expiresAt": "2026-12-01T10:05:00.000Z"})
	})
	if _, err := c.Media.Download(ctx, "cr1", "ma2", "full"); err == nil || !strings.Contains(err.Error(), "origin") {
		t.Fatalf("foreign grant url: %v", err)
	}
}

func TestLeaseLifecycleAndHandoff(t *testing.T) {
	m := newMockAPI(t)
	var mu sync.Mutex
	var actions []map[string]any
	var acquireKey string
	m.handle("POST", "/partner/v1/accounts/cr1/conversations/cv1/lease", func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		var req map[string]any
		_ = json.Unmarshal(b, &req)
		mu.Lock()
		actions = append(actions, req)
		if req["action"] == "acquire" {
			acquireKey = r.Header.Get("Idempotency-Key")
		}
		mu.Unlock()
		switch {
		case req["action"] == "release":
			writeJSON(w, 200, map[string]any{"conversationId": "cv1", "released": true})
		case req["action"] == "renew" && req["fencingToken"] != "7": // sent as the decimal string
			writeJSON(w, 409, map[string]any{"code": "STALE_FENCING_TOKEN", "error": "stale fencing token"})
		default:
			writeJSON(w, 200, map[string]any{"conversationId": "cv1", "fencingToken": "7", "expiresAt": "2026-12-01T10:01:00.000Z",
				"holder": "APPLICATION", "heldByYou": true, "released": false})
		}
	})
	m.handle("GET", "/partner/v1/accounts/cr1/conversations/cv1/lease", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, 200, map[string]any{"conversationId": "cv1", "lease": nil, "handoff": nil,
			"automation": map[string]any{"paused": true, "reason": "HUMAN_REPLIED", "resumesAt": "2026-12-01T10:05:00Z"}})
	})
	var handoffBody map[string]any
	m.handle("POST", "/partner/v1/accounts/cr1/conversations/cv1/handoff", func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		_ = json.Unmarshal(b, &handoffBody)
		writeJSON(w, 200, map[string]any{"conversationId": "cv1", "status": "HANDED_TO_HUMAN", "to": "HUMAN", "applicationId": nil})
	})
	c, _ := m.newTestClient(t, nil)
	ctx := ctxTimeout(t, 5*time.Second)
	lease, err := c.Conversations.AcquireLease(ctx, "cr1", "cv1", 0)
	if err != nil || lease.FencingToken != "7" || !lease.HeldByYou {
		t.Fatalf("lease = %+v, %v", lease, err)
	}
	if _, err := c.Conversations.RenewLease(ctx, "cr1", "cv1", lease.FencingToken, 30*time.Second); err != nil {
		t.Fatal(err)
	}
	_, err = c.Conversations.RenewLease(ctx, "cr1", "cv1", "6", 30*time.Second)
	var stale *StaleFencingTokenError
	var conflict *ConflictError
	if !errors.As(err, &stale) || !errors.As(err, &conflict) {
		t.Fatalf("stale renew err = %v", err)
	}
	if rel, err := c.Conversations.ReleaseLease(ctx, "cr1", "cv1", lease.FencingToken); err != nil || !rel.Released {
		t.Fatalf("release = %+v, %v", rel, err)
	}
	state, err := c.Conversations.GetLease(ctx, "cr1", "cv1")
	if err != nil || state.Lease != nil || !state.Automation.Paused || *state.Automation.Reason != "HUMAN_REPLIED" {
		t.Fatalf("state = %+v, %v", state, err)
	}
	token := FencingToken("7")
	res, err := c.Conversations.Handoff(ctx, "cr1", "cv1", HandoffInput{Reason: "buyer_requested_human", FencingToken: &token})
	if err != nil || res.Status != "HANDED_TO_HUMAN" {
		t.Fatalf("handoff = %+v, %v", res, err)
	}
	if !reflect.DeepEqual(handoffBody, map[string]any{"reason": "buyer_requested_human", "fencingToken": "7"}) {
		t.Fatalf("handoff body = %v (no note)", handoffBody)
	}
	if actions[0]["action"] != "acquire" || actions[0]["ttlSeconds"] != float64(60) || acquireKey != "" || actions[3]["action"] != "release" {
		t.Fatalf("actions = %v, acquire key %q", actions, acquireKey)
	}
	for _, ttl := range []time.Duration{14 * time.Second, 301 * time.Second, 1500 * time.Millisecond} {
		if _, err := c.Conversations.AcquireLease(ctx, "cr1", "cv1", ttl); err == nil {
			t.Fatalf("ttl %s accepted", ttl)
		}
	}
	if len(actions) != 4 {
		t.Fatalf("a refused TTL reached the server: %d calls", len(actions))
	}
}

func TestCoordinationRefusalsAreTypedAndNeverRetried(t *testing.T) {
	for _, tc := range []struct {
		code string
		is   func(error) bool
	}{
		{CodeAutomationPaused, func(e error) bool { var x *AutomationPausedError; return errors.As(e, &x) }},
		{CodeLeaseHeld, func(e error) bool { var x *LeaseHeldError; return errors.As(e, &x) }},
		{CodeConversationAdvanced, func(e error) bool { var x *ConversationAdvancedError; return errors.As(e, &x) }},
	} {
		m := newMockAPI(t)
		var calls atomic.Int64
		m.handle("POST", "/partner/v1/accounts/cr1/conversations/cv1/lease", func(w http.ResponseWriter, r *http.Request) {
			calls.Add(1)
			w.Header().Set("Retry-After", "300")
			writeJSON(w, 409, map[string]any{"code": tc.code, "error": "busy"})
		})
		c, _ := m.newTestClient(t, nil)
		ran := false
		err := c.Conversations.HoldLease(ctxTimeout(t, 5*time.Second), "cr1", "cv1", func(context.Context, *HeldLease) error { ran = true; return nil })
		var api *APIError
		if !tc.is(err) || !errors.As(err, &api) || api.RetryAfter != 300*time.Second || ran || calls.Load() != 1 {
			t.Fatalf("%s: err %v, ran %v, calls %d", tc.code, err, ran, calls.Load())
		}
	}
}

func leaseServer(t *testing.T, m *mockAPI, conversation string, token func() string, renew func() (int, map[string]any)) *[]string {
	t.Helper()
	var mu sync.Mutex
	actions := []string{}
	m.handle("POST", "/partner/v1/accounts/cr1/conversations/"+conversation+"/lease", func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		var req map[string]any
		_ = json.Unmarshal(b, &req)
		mu.Lock()
		actions = append(actions, req["action"].(string))
		mu.Unlock()
		switch req["action"] {
		case "release":
			writeJSON(w, 200, map[string]any{"conversationId": conversation, "released": true})
		case "renew":
			if renew != nil {
				status, body := renew()
				if status != 200 {
					writeJSON(w, status, body)
					return
				}
			}
			fallthrough
		default:
			writeJSON(w, 200, map[string]any{"conversationId": conversation, "fencingToken": token(),
				"expiresAt": time.Now().Add(30 * time.Second).UTC().Format(time.RFC3339Nano), "holder": "APPLICATION", "heldByYou": true})
		}
	})
	return &actions
}

func TestHoldLeaseRenewsWithTheCurrentTokenAndReleases(t *testing.T) {
	m := newMockAPI(t)
	var n atomic.Int64
	actions := leaseServer(t, m, "cv1", func() string { return strconv.FormatInt(n.Add(1), 10) }, nil)
	c, _ := m.newTestClient(t, nil)
	err := c.Conversations.HoldLease(ctxTimeout(t, 5*time.Second), "cr1", "cv1", func(ctx context.Context, held *HeldLease) error {
		first := held.FencingToken()
		time.Sleep(300 * time.Millisecond)
		if held.FencingToken() == first {
			t.Errorf("the renewed token is not visible to fn")
		}
		return ctx.Err()
	}, WithLeaseRenewEvery(50*time.Millisecond))
	got := strings.Join(*actions, ",")
	if err != nil || !strings.HasPrefix(got, "acquire,renew") || !strings.HasSuffix(got, ",release") {
		t.Fatalf("err %v, actions %s", err, got)
	}
}

func TestHoldLeaseLosesTheLeaseOnARefusedRenewalAndDoesNotRelease(t *testing.T) {
	m := newMockAPI(t)
	actions := leaseServer(t, m, "cv1", func() string { return "7" }, func() (int, map[string]any) {
		return 409, map[string]any{"code": CodeStaleFencingToken, "error": "a person took over"}
	})
	c, _ := m.newTestClient(t, nil)
	var cause error
	_ = c.Conversations.HoldLease(ctxTimeout(t, 5*time.Second), "cr1", "cv1", func(ctx context.Context, held *HeldLease) error {
		<-ctx.Done()
		cause = context.Cause(ctx)
		return nil
	}, WithLeaseRenewEvery(20*time.Millisecond))
	var lost *LeaseLostError
	if !errors.As(cause, &lost) || lost.Reason != CodeStaleFencingToken {
		t.Fatalf("cause = %v", cause)
	}
	if strings.Contains(strings.Join(*actions, ","), "release") {
		t.Fatalf("a lost lease was released: %v", *actions)
	}
}

func TestManyLeasesAtOnceAndObserveEndsOnlyTheNamedHold(t *testing.T) {
	m := newMockAPI(t)
	tokens := map[string]string{"cv_a": "11", "cv_b": "12", "cv_c": "13"}
	actions := map[string]*[]string{}
	for conv, tok := range tokens {
		tok := tok
		actions[conv] = leaseServer(t, m, conv, func() string { return tok }, nil)
	}
	c, _ := m.newTestClient(t, nil)
	ctx := ctxTimeout(t, 5*time.Second)
	var wg sync.WaitGroup
	var mu sync.Mutex
	outcome := map[string]string{}
	release := make(chan struct{})
	held := make(chan struct{}, 3)
	for conv := range tokens {
		wg.Add(1)
		go func(conv string) {
			defer wg.Done()
			_ = c.Conversations.HoldLease(ctx, "cr1", conv, func(ctx context.Context, _ *HeldLease) error {
				held <- struct{}{}
				select {
				case <-release:
					mu.Lock()
					outcome[conv] = "finished"
					mu.Unlock()
				case <-ctx.Done():
					var lost *LeaseLostError
					errors.As(context.Cause(ctx), &lost)
					mu.Lock()
					outcome[conv] = lost.Reason
					mu.Unlock()
				}
				return nil
			})
		}(conv)
	}
	for range tokens {
		<-held
	}
	lostEvent := func(conv, token string) *Event {
		data, _ := json.Marshal(map[string]any{"conversationId": conv, "fencingToken": token, "reason": "HUMAN_REPLIED"})
		return &Event{EventID: "evt_" + conv, Type: EventLeaseLost, CreatorID: "cr1", Data: data}
	}
	if c.Conversations.ObserveLeaseEvent(lostEvent("cv_b", "999")) {
		t.Fatal("an older token ended the hold")
	}
	if !c.Conversations.ObserveLeaseEvent(lostEvent("cv_b", "12")) {
		t.Fatal("lease.lost did not end the hold")
	}
	time.Sleep(50 * time.Millisecond)
	close(release)
	wg.Wait()
	if !reflect.DeepEqual(outcome, map[string]string{"cv_a": "finished", "cv_b": "HUMAN_REPLIED", "cv_c": "finished"}) {
		t.Fatalf("outcome = %v", outcome)
	}
	for conv, acts := range actions {
		released := strings.Contains(strings.Join(*acts, ","), "release")
		if released != (conv != "cv_b") {
			t.Fatalf("%s released = %v", conv, released)
		}
	}
}

func TestMassMessagesAutomationsAndBulk(t *testing.T) {
	m := newMockAPI(t)
	m.handle("POST", "/partner/v1/accounts/cr1/mass-messages", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, 201, map[string]any{"massMessage": map[string]any{"id": "mm1", "status": "DRAFT", "recipientCount": 3}, "quote": nil})
	})
	var queued []map[string]any
	m.handle("POST", "/partner/v1/accounts/cr1/mass-messages/mm1/queue", func(w http.ResponseWriter, r *http.Request) {
		var body map[string]any
		_ = json.NewDecoder(r.Body).Decode(&body)
		queued = append(queued, body)
		writeJSON(w, 200, map[string]any{"massMessage": map[string]any{"id": "mm1", "status": "QUEUED"}})
	})
	m.handle("GET", "/partner/v1/accounts/cr1/message-automations", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, 200, map[string]any{"triggers": []string{"NEW_SUBSCRIBER"}, "rules": []map[string]any{{"trigger": "NEW_SUBSCRIBER", "enabled": true}}})
	})
	m.handle("PUT", "/partner/v1/accounts/cr1/message-automations/NEW_SUBSCRIBER", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, 200, map[string]any{"rule": map[string]any{"trigger": "NEW_SUBSCRIBER", "enabled": false}})
	})
	m.handle("POST", opBulkSendMessages.Path, func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, 207, map[string]any{"items": []map[string]any{
			{"index": 0, "status": 201, "message": map[string]any{"id": "m1"}},
			{"index": 1, "status": 403, "error": map[string]any{"code": "FORBIDDEN", "error": "no grant"}},
		}})
	})
	c, _ := m.newTestClient(t, nil)
	ctx := ctxTimeout(t, 5*time.Second)
	created, err := c.MassMessages.Create(ctx, "cr1", MassMessageInput{Body: "hello all"})
	if err != nil || created.MassMessage.ID != "mm1" || created.MassMessage.RecipientCount != 3 || created.Quote != nil {
		t.Fatalf("mm = %+v %v", created, err)
	}
	if mm, err := c.MassMessages.Queue(ctx, "cr1", "mm1", QueueMassMessageInput{}); err != nil || mm.Status != model.MassMessageStatusQueued {
		t.Fatalf("queue = %+v %v", mm, err)
	}
	if _, err := c.MassMessages.Queue(ctx, "cr1", "mm1", QueueMassMessageInput{Authorship: AuthorshipHumanAuthored, OperatorRef: "crm-op-17"}); err != nil {
		t.Fatal(err)
	}
	if _, err := c.MassMessages.Queue(ctx, "cr1", "mm1", QueueMassMessageInput{Authorship: AuthorshipHumanAuthored}); err == nil {
		t.Fatal("an operator authorship without OperatorRef was sent")
	}
	if fmt.Sprint(queued) != "[map[authorship:AI_AUTOMATED] map[authorship:HUMAN_AUTHORED operatorRef:crm-op-17]]" {
		t.Fatalf("queue bodies = %v (the body declares who presses send)", queued)
	}
	list, err := c.Automations.List(ctx, "cr1")
	if err != nil || len(list.Rules) != 1 || !list.Rules[0].Enabled {
		t.Fatalf("automations = %+v %v", list, err)
	}
	if rule, err := c.Automations.Put(ctx, "cr1", "NEW_SUBSCRIBER", AutomationInput{Enabled: model.Ptr(false), Body: "welcome"}); err != nil || rule.Enabled {
		t.Fatalf("put = %+v %v", rule, err)
	}
	results, err := c.Bulk.SendMessages(ctx, []BulkMessage{{CreatorID: "cr1", ConversationID: "cv1", Body: "a"}, {CreatorID: "cr2", ConversationID: "cv2", Body: "b"}},
		WithIdempotencyKey("batch_1"))
	if err != nil || len(results) != 2 || results[0].Message.ID != "m1" || results[1].Err == nil || results[1].Err.Code != "FORBIDDEN" {
		t.Fatalf("bulk = %+v %v", results, err)
	}
	var bulkReq *http.Request
	for _, r := range m.recorded() {
		if r.URL.Path == opBulkSendMessages.Path {
			bulkReq = r
		}
	}
	raw := string(m.bodyOf(bulkReq))
	if !strings.HasPrefix(raw, `{"items":[`) || strings.Contains(raw, "idempotencyKey") || strings.Count(raw, AuthorshipAIAutomated) != 2 ||
		bulkReq.Header.Get("Idempotency-Key") != "batch_1" {
		t.Fatalf("bulk body = %s, key %q", raw, bulkReq.Header.Get("Idempotency-Key"))
	}
	sum := sha256.Sum256([]byte("evva.bulk.messages.v1:batch_1:0"))
	if got := BulkItemIdempotencyKey("batch_1", 0); got != base64.RawURLEncoding.EncodeToString(sum[:]) || len(got) != 43 {
		t.Fatalf("derived item key %q", got)
	}
	tooMany := make([]BulkMessage, MaxBulkItems+1)
	if _, err := c.Bulk.SendMessages(ctx, tooMany); err == nil {
		t.Fatal("an oversized batch was accepted")
	}
}

func TestPathSegmentsAreEscaped(t *testing.T) {
	m := newMockAPI(t)
	m.handle("GET", "/partner/v1/accounts/a%2Fb%3Fc/conversations/x%20y/context", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, 200, map[string]any{"buyerRef": "buyer_3Jq9xW0bT6vLkP2sRz8nYA", "label": "Fan 7", "isSubscriber": true, "tier": "TOP"})
	})
	c, _ := m.newTestClient(t, nil)
	ctxObj, err := c.Conversations.Context(ctxTimeout(t, 5*time.Second), "a/b?c", "x y")
	if err != nil || ctxObj.BuyerRef == nil || *ctxObj.BuyerRef != "buyer_3Jq9xW0bT6vLkP2sRz8nYA" || !ctxObj.IsSubscriber || ctxObj.Tier != "TOP" {
		t.Fatalf("context = %+v, %v", ctxObj, err)
	}
}

func TestEventsListMarksTheSource(t *testing.T) {
	m := newMockAPI(t)
	m.handle("GET", opListEvents.Path, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("after") != "c0" || r.URL.Query().Get("limit") != strconv.Itoa(5) {
			w.WriteHeader(400)
			return
		}
		writeJSON(w, 200, map[string]any{"items": []map[string]any{{"eventId": "e1", "type": EventMessageReceived, "cursor": "c1",
			"data": map[string]any{"messageId": "m1", "conversationId": "cv1"}}}, "nextCursor": "c1", "hasMore": false})
	})
	c, _ := m.newTestClient(t, nil)
	page, err := c.Events.List(ctxTimeout(t, 5*time.Second), "c0", 5)
	if err != nil || len(page.Events) != 1 || page.Events[0].Source != SourceFeed {
		t.Fatalf("page = %+v, %v", page, err)
	}
	var data MessageEventData
	if err := page.Events[0].DecodeData(&data); err != nil || data.MessageID != "m1" {
		t.Fatalf("data = %+v, %v", data, err)
	}
}

func TestServerCheckpointsFollowTheServedConsumerGroupProtocol(t *testing.T) {
	// GET acquires/renews the partition lease, POST commits under its token.
	m := newMockAPI(t)
	var queries []string
	var mu sync.Mutex
	m.handle("GET", opGetEventCheckpoint.Path, func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		queries = append(queries, r.URL.RawQuery)
		mu.Unlock()
		writeJSON(w, 200, map[string]any{"consumer": "bot", "cursor": "c9", "fencingToken": "3",
			"leaseExpiresAt": "2026-12-01T10:00:30.000Z", "partitions": []int{0, 1}})
	})
	m.handle("POST", opGetEventCheckpoint.Path, func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, 200, map[string]any{"consumer": "bot", "leaseExpiresAt": "2026-12-01T10:00:30.000Z"})
	})
	c, _ := m.newTestClient(t, nil)
	ctx := ctxTimeout(t, 5*time.Second)
	cp, err := c.Events.GetCheckpoint(ctx, "bot", &CheckpointOptions{Partitions: []int{0, 1}})
	if err != nil || cp.Cursor != "c9" || cp.FencingToken != "3" || cp.Consumer != "bot" || len(cp.Partitions) != 2 || cp.LeaseExpiresAt.IsZero() {
		t.Fatalf("checkpoint = %+v, %v", cp, err)
	}
	if _, err := c.Events.GetCheckpoint(ctx, "bot", &CheckpointOptions{FencingToken: cp.FencingToken}); err != nil {
		t.Fatal(err)
	}
	if err := c.Events.CommitCheckpoint(ctx, "bot", "c10", cp.FencingToken); err != nil {
		t.Fatal(err)
	}
	if err := c.Events.CommitCheckpoint(ctx, "bot", "c10", ""); err == nil {
		t.Fatal("a commit without the fencing token was sent")
	}
	if len(queries) != 2 || queries[0] != "consumer=bot&partitions=0%2C1" || queries[1] != "consumer=bot&fencingToken=3" {
		t.Fatalf("queries = %v", queries)
	}
	var post *http.Request
	for _, r := range m.recorded() {
		if r.Method == "POST" {
			post = r
		}
	}
	if got := string(m.bodyOf(post)); got != `{"consumer":"bot","cursor":"c10","fencingToken":"3"}` {
		t.Fatalf("commit body = %s", got)
	}
}

func TestUploadSendsAMultipartSessionPartByPartAndAbortsOnFailure(t *testing.T) {
	payload := []byte("0123456789") // 10 bytes: parts of 4, 4 and 2
	for _, failPart := range []int{0, 2} {
		m := newMockAPI(t)
		var mu sync.Mutex
		var created map[string]any
		var signed [][]int
		stored := map[int][]byte{}
		finalized, aborted := 0, 0
		m.handle("POST", "/partner/v1/accounts/cr1/media/uploads", func(w http.ResponseWriter, r *http.Request) {
			b, _ := io.ReadAll(r.Body)
			mu.Lock()
			_ = json.Unmarshal(b, &created)
			mu.Unlock()
			writeJSON(w, 201, map[string]any{"uploadSession": map[string]any{"id": "us9", "kind": "video", "mimeType": "video/mp4",
				"sizeBytes": 10, "expiresAt": "2026-12-02T11:00:00.000Z"}, "library": "public",
				"upload": map[string]any{"method": "MULTIPART", "partSizeBytes": 4, "partCount": 3, "maxConcurrency": 1}})
		})
		m.handle("POST", "/partner/v1/accounts/cr1/media/uploads/us9/parts", func(w http.ResponseWriter, r *http.Request) {
			var req struct {
				PartNumbers []int `json:"partNumbers"`
			}
			_ = json.NewDecoder(r.Body).Decode(&req)
			mu.Lock()
			signed = append(signed, req.PartNumbers)
			mu.Unlock()
			parts := []map[string]any{}
			for _, n := range req.PartNumbers {
				parts = append(parts, map[string]any{"partNumber": n, "url": m.srv.URL + "/storage/us9/" + strconv.Itoa(n), "expiresInSec": 900})
			}
			writeJSON(w, 200, map[string]any{"parts": parts})
		})
		for n := 1; n <= 3; n++ {
			n := n
			m.handleRaw("/storage/us9/"+strconv.Itoa(n), func(w http.ResponseWriter, r *http.Request) {
				b, _ := io.ReadAll(r.Body)
				if r.Method != "PUT" || r.Header.Get("Authorization") != "" || r.ContentLength != int64(len(b)) {
					w.WriteHeader(400)
					return
				}
				if n == failPart {
					w.WriteHeader(403) // a refused part is not retried
					return
				}
				mu.Lock()
				stored[n] = b
				mu.Unlock()
				w.WriteHeader(200)
			})
		}
		m.handle("POST", "/partner/v1/accounts/cr1/media/uploads/us9/finalize", func(w http.ResponseWriter, r *http.Request) {
			mu.Lock()
			finalized++
			mu.Unlock()
			writeJSON(w, 201, map[string]any{"asset": map[string]any{"id": "ma9", "kind": "video", "mimeType": "video/mp4", "sizeBytes": 10,
				"status": "processing", "createdAt": "2026-12-02T10:00:00.000Z"}, "replayed": false})
		})
		m.handle("POST", "/partner/v1/accounts/cr1/media/uploads/us9/abort", func(w http.ResponseWriter, r *http.Request) {
			mu.Lock()
			aborted++
			mu.Unlock()
			w.WriteHeader(204)
		})
		c, _ := m.newTestClient(t, nil)
		// A single-pass body: each part is buffered, so the multipart path needs no seekable source.
		body := io.MultiReader(bytes.NewReader(payload[:3]), bytes.NewReader(payload[3:]))
		asset, err := c.Media.Upload(ctxTimeout(t, 5*time.Second), "cr1", UploadInput{Kind: "video", MimeType: "video/mp4",
			Size: int64(len(payload)), SHA256: hex.EncodeToString(func() []byte { s := sha256.Sum256(payload); return s[:] }()),
			Body: body}) // multipart is automatic: no option needed
		mu.Lock()
		if created["supportsResumable"] != true {
			t.Fatalf("create request = %v", created)
		}
		if failPart == 0 {
			if err != nil || asset.ID != "ma9" || finalized != 1 || aborted != 0 {
				t.Fatalf("asset %+v, err %v, finalized %d, aborted %d", asset, err, finalized, aborted)
			}
			if string(stored[1]) != "0123" || string(stored[2]) != "4567" || string(stored[3]) != "89" || !reflect.DeepEqual(signed, [][]int{{1, 2, 3}}) {
				t.Fatalf("stored %s, signed %v", storedParts(stored), signed)
			}
		} else if err == nil || finalized != 0 || aborted != 1 || stored[3] != nil {
			t.Fatalf("failed part %d: err %v, finalized %d, aborted %d, stored %s", failPart, err, finalized, aborted, storedParts(stored))
		}
		mu.Unlock()
	}
}

// storedParts prints the parts storage received, in part order.
func storedParts(stored map[int][]byte) string {
	parts := make([]string, 0, len(stored))
	for n := 1; n <= len(stored)+1; n++ {
		if b, ok := stored[n]; ok {
			parts = append(parts, fmt.Sprintf("%d:%q", n, b))
		}
	}
	return "[" + strings.Join(parts, " ") + "]"
}
