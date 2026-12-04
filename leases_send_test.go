package evvapartner

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"sync"
	"testing"
	"time"

	"go.evvahub.com/partner/model"
)

// tokenRecorder answers the send, paid-send, edit and retract routes of one conversation and records the fencingToken
// each request carried ("<none>" when it named none; a retraction carries it in the query).
type tokenRecorder struct {
	mu   sync.Mutex
	seen []string
}

func (r *tokenRecorder) tokens() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]string(nil), r.seen...)
}

func (r *tokenRecorder) serve(t *testing.T, m *mockAPI, creator, conversation string) {
	t.Helper()
	record := func(req *http.Request) {
		b, _ := io.ReadAll(req.Body)
		var body map[string]any
		_ = json.Unmarshal(b, &body)
		tok, ok := body["fencingToken"].(string)
		if !ok {
			tok = "<none>"
		}
		r.mu.Lock()
		r.seen = append(r.seen, req.Method+" "+tok)
		r.mu.Unlock()
	}
	base := "/partner/v1/accounts/" + creator + "/conversations/" + conversation
	m.handle("POST", base+"/messages", func(w http.ResponseWriter, req *http.Request) {
		record(req)
		writeJSON(w, 201, map[string]any{"message": map[string]any{"id": "m1", "conversationId": conversation}})
	})
	m.handle("POST", base+"/paid-messages", func(w http.ResponseWriter, req *http.Request) {
		record(req)
		writeJSON(w, 201, map[string]any{"messageRef": "pm1"})
	})
	m.handle("PATCH", base+"/messages/m1", func(w http.ResponseWriter, req *http.Request) {
		record(req)
		writeJSON(w, 200, map[string]any{"revision": 2})
	})
	m.handle("DELETE", base+"/messages/m1", func(w http.ResponseWriter, req *http.Request) {
		tok := req.URL.Query().Get("fencingToken")
		if tok == "" {
			tok = "<none>"
		}
		r.mu.Lock()
		r.seen = append(r.seen, req.Method+" "+tok)
		r.mu.Unlock()
		w.WriteHeader(http.StatusNoContent)
	})
}

// bulkRecorder answers the bulk route and records each item's "<creator>/<conversation> <token>".
func bulkRecorder(t *testing.T, m *mockAPI) func() []string {
	t.Helper()
	var mu sync.Mutex
	var seen []string
	m.handle("POST", opBulkSendMessages.Path, func(w http.ResponseWriter, req *http.Request) {
		var body struct {
			Items []map[string]any `json:"items"`
		}
		_ = json.NewDecoder(req.Body).Decode(&body)
		results := make([]map[string]any, len(body.Items))
		mu.Lock()
		for i, it := range body.Items {
			tok, ok := it["fencingToken"].(string)
			if !ok {
				tok = "<none>"
			}
			seen = append(seen, fmt.Sprintf("%v/%v %s", it["creatorId"], it["conversationId"], tok))
			results[i] = map[string]any{"index": i, "status": 201, "message": map[string]any{"id": fmt.Sprintf("b%d", i)}}
		}
		mu.Unlock()
		writeJSON(w, 207, map[string]any{"items": results})
	})
	return func() []string {
		mu.Lock()
		defer mu.Unlock()
		return append([]string(nil), seen...)
	}
}

var paidInput = PaidMessageInput{Price: MinorUnits(500, "USD"), Attachments: []PaidAttachment{{MediaAssetID: "ma1"}}}

func TestEverySendAndEditUnderAHoldCarriesTheCurrentToken(t *testing.T) {
	m := newMockAPI(t)
	leaseServer(t, m, "cv1", func() string { return "7" }, nil)
	var here, otherConversation, otherCreator tokenRecorder
	here.serve(t, m, "cr1", "cv1")
	otherConversation.serve(t, m, "cr1", "cv2")
	otherCreator.serve(t, m, "cr2", "cv1")
	bulk := bulkRecorder(t, m)
	c, _ := m.newTestClient(t, nil)
	ctx := ctxTimeout(t, 5*time.Second)
	bulkItems := []BulkMessage{{CreatorID: "cr1", ConversationID: "cv1", Body: "x"}, {CreatorID: "cr1", ConversationID: "cv2", Body: "y"},
		{CreatorID: "cr2", ConversationID: "cv1", Body: "z"}}

	err := c.Conversations.HoldLease(ctx, "cr1", "cv1", func(ctx context.Context, held *HeldLease) error {
		steps := []func() error{
			func() error { _, err := held.SendText(ctx, "a"); return err },
			// The hold's current token replaces whatever the input carried.
			func() error { _, err := held.Send(ctx, SendMessageInput{Body: "b", FencingToken: "3"}); return err },
			func() error { _, err := held.SendPaid(ctx, paidInput); return err },
			func() error {
				_, err := held.Edit(ctx, "m1", EditMessageInput{Body: model.Value("c"), ExpectedRevision: 1})
				return err
			},
			// The client's own services attach the token of the lease it holds on that conversation.
			func() error { _, err := c.Messages.SendText(ctx, "cr1", "cv1", "d"); return err },
			func() error { _, err := c.PaidMessages.Send(ctx, "cr1", "cv1", paidInput); return err },
			func() error {
				_, err := c.Messages.Edit(ctx, "cr1", "cv1", "m1", EditMessageInput{Body: model.Value("e"), ExpectedRevision: 2})
				return err
			},
			func() error { return held.Retract(ctx, "m1") },
			func() error { return c.Messages.Retract(ctx, "cr1", "cv1", "m1", RetractMessageInput{}) },
			// Each bulk item on the held conversation carries the token; the others carry none.
			func() error { _, err := c.Bulk.SendMessages(ctx, bulkItems); return err },
			// No lease held there: nothing to attach.
			func() error { _, err := c.Messages.SendText(ctx, "cr1", "cv2", "f"); return err },
			func() error { _, err := c.Messages.SendText(ctx, "cr2", "cv1", "g"); return err },
		}
		for i, step := range steps {
			if err := step(); err != nil {
				return fmt.Errorf("step %d: %w", i, err)
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	want := []string{"POST 7", "POST 7", "POST 7", "PATCH 7", "POST 7", "POST 7", "PATCH 7", "DELETE 7", "DELETE 7"}
	if got := here.tokens(); fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatalf("under the lease: %v, want %v", got, want)
	}
	if got := otherConversation.tokens(); fmt.Sprint(got) != "[POST <none>]" {
		t.Fatalf("another conversation: %v", got)
	}
	if got := otherCreator.tokens(); fmt.Sprint(got) != "[POST <none>]" {
		t.Fatalf("another creator's conversation: %v", got)
	}
	if got := fmt.Sprint(bulk()); got != "[cr1/cv1 7 cr1/cv2 <none> cr2/cv1 <none>]" {
		t.Fatalf("bulk items: %s", got)
	}
	// Released: the conversation is no longer leased by this client.
	if _, err := c.Messages.SendText(ctx, "cr1", "cv1", "h"); err != nil {
		t.Fatal(err)
	}
	if err := c.Messages.Retract(ctx, "cr1", "cv1", "m1", RetractMessageInput{}); err != nil {
		t.Fatal(err)
	}
	if got := here.tokens(); fmt.Sprint(got[len(got)-2:]) != "[POST <none> DELETE <none>]" {
		t.Fatalf("after the release: %v", got)
	}
}

func TestALostHoldRefusesLocallyAndNeverSendsTokenLess(t *testing.T) {
	m := newMockAPI(t)
	leaseServer(t, m, "cv1", func() string { return "7" }, func() (int, map[string]any) {
		return 409, map[string]any{"code": CodeStaleFencingToken, "error": "a person took over"}
	})
	var here tokenRecorder
	here.serve(t, m, "cr1", "cv1")
	bulk := bulkRecorder(t, m)
	c, _ := m.newTestClient(t, nil)
	ctx := ctxTimeout(t, 5*time.Second)

	var refusals []error
	var explicit error
	_ = c.Conversations.HoldLease(ctx, "cr1", "cv1", func(holdCtx context.Context, held *HeldLease) error {
		<-holdCtx.Done()
		if held.Lost() == nil {
			t.Error("Lost() is nil after the renewal was refused")
		}
		_, e1 := held.SendText(ctx, "a")
		_, e2 := held.SendPaid(ctx, paidInput)
		_, e3 := held.Edit(ctx, "m1", EditMessageInput{Body: model.Value("b"), ExpectedRevision: 1})
		_, e4 := c.Messages.SendText(ctx, "cr1", "cv1", "c")
		_, e5 := c.PaidMessages.Send(ctx, "cr1", "cv1", paidInput)
		_, e6 := c.Messages.Edit(ctx, "cr1", "cv1", "m1", EditMessageInput{Body: model.Value("d"), ExpectedRevision: 1})
		e7 := held.Retract(ctx, "m1")
		e8 := c.Messages.Retract(ctx, "cr1", "cv1", "m1", RetractMessageInput{})
		// One item on the lost conversation refuses the whole batch: nothing is sent, nothing dropped silently.
		_, e9 := c.Bulk.SendMessages(ctx, []BulkMessage{{CreatorID: "cr1", ConversationID: "cv9", Body: "a"},
			{CreatorID: "cr1", ConversationID: "cv1", Body: "b"}})
		refusals = []error{e1, e2, e3, e4, e5, e6, e7, e8, e9}
		// A token the caller names is sent as given: the server judges it.
		_, explicit = c.Messages.Send(ctx, "cr1", "cv1", SendMessageInput{Body: "e", FencingToken: "9"})
		return nil
	}, WithLeaseRenewEvery(20*time.Millisecond))

	for i, err := range refusals {
		var lost *LeaseLostError
		if !errors.As(err, &lost) || lost.Reason != CodeStaleFencingToken || !IsLeaseRefusal(err) {
			t.Errorf("refusal %d = %v, want the hold's *LeaseLostError", i, err)
		}
	}
	if explicit != nil {
		t.Fatalf("explicit token: %v", explicit)
	}
	if got := here.tokens(); fmt.Sprint(got) != "[POST 9]" {
		t.Fatalf("requests that reached the API: %v (none token-less, only the explicit one)", got)
	}
	if got := bulk(); len(got) != 0 {
		t.Fatalf("a bulk batch reached the API: %v", got)
	}
}

func TestIsLeaseRefusalNamesTheCoordinationRefusals(t *testing.T) {
	api := func(code string) error {
		return conflictFor(&APIError{StatusCode: 409, Code: code, Message: code})
	}
	for _, tc := range []struct {
		err  error
		want bool
	}{
		{api(CodeLeaseHeld), true},
		{api(CodeStaleFencingToken), true},
		{api(CodeAutomationPaused), true},
		{fmt.Errorf("send: %w", api(CodeStaleFencingToken)), true},
		{&LeaseLostError{ConversationID: "cv1", Reason: "HUMAN_REPLIED"}, true},
		{api(CodeConversationAdvanced), false},
		{api(CodeIdempotencyKeyReused), false},
		{api("SOMETHING_ELSE"), false},
		{errors.New("network down"), false},
		{nil, false},
	} {
		if got := IsLeaseRefusal(tc.err); got != tc.want {
			t.Errorf("IsLeaseRefusal(%v) = %v, want %v", tc.err, got, tc.want)
		}
	}
}

func TestAIFanReplyUnderAHoldCarriesTheTokenAndALostHoldRefusesIt(t *testing.T) {
	m := newMockAPI(t)
	var mu sync.Mutex
	var sent []map[string]any
	m.handle("POST", "/partner/v1/accounts/cr1/ai/fan-replies/sends", func(w http.ResponseWriter, r *http.Request) {
		var body map[string]any
		_ = json.NewDecoder(r.Body).Decode(&body)
		mu.Lock()
		sent = append(sent, body)
		mu.Unlock()
		writeJSON(w, 201, map[string]any{"message": map[string]any{"ref": "m1"}, "alreadySent": false})
	})
	refuse := make(chan struct{})
	leaseServer(t, m, "cv1", func() string { return "7" }, func() (int, map[string]any) {
		<-refuse
		return 409, map[string]any{"code": CodeStaleFencingToken, "error": "a person took over"}
	})
	c, _ := m.newTestClient(t, nil)
	ctx := ctxTimeout(t, 5*time.Second)
	reply := model.AiFanReplySendRequest{Body: "Hi!", Authorship: model.Ptr(AuthorshipAIAutomated)}
	var afterLoss []error
	_ = c.Conversations.HoldLease(ctx, "cr1", "cv1", func(holdCtx context.Context, held *HeldLease) error {
		if _, err := held.SendAIFanReply(ctx, reply); err != nil {
			t.Error(err)
		}
		other := reply
		other.ConversationRef = "cv1"
		if _, err := c.Messages.SendAIFanReply(ctx, "cr1", other); err != nil {
			t.Error(err)
		}
		other.ConversationRef = "cv2" // not held: no token
		if _, err := c.Messages.SendAIFanReply(ctx, "cr1", other); err != nil {
			t.Error(err)
		}
		close(refuse)
		<-holdCtx.Done()
		_, e1 := held.SendAIFanReply(ctx, reply)
		other.ConversationRef = "cv1"
		_, e2 := c.Messages.SendAIFanReply(ctx, "cr1", other)
		afterLoss = []error{e1, e2}
		return nil
	}, WithLeaseRenewEvery(20*time.Millisecond))
	mu.Lock()
	defer mu.Unlock()
	var got []string
	for _, b := range sent {
		got = append(got, fmt.Sprintf("%v:%v", b["conversationRef"], b["fencingToken"]))
	}
	if fmt.Sprint(got) != "[cv1:7 cv1:7 cv2:<nil>]" {
		t.Fatalf("sends = %v", got)
	}
	for i, err := range afterLoss {
		var lost *LeaseLostError
		if !errors.As(err, &lost) || !IsLeaseRefusal(err) {
			t.Errorf("after the loss %d: %v", i, err)
		}
	}
	held := conflictFor(&APIError{StatusCode: 409, Code: CodeLeaseHeld})
	if !IsLeaseRefusal(&ValidationError{&APIError{StatusCode: 422, Code: CodeConversationHeld}}) || !IsLeaseRefusal(held) {
		t.Fatal("422 CONVERSATION_HELD is a lease refusal")
	}
}

func TestBulkItemRefusalsAreTypedPerItem(t *testing.T) {
	m := newMockAPI(t)
	m.handle("POST", opBulkSendMessages.Path, func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, 207, map[string]any{"items": []map[string]any{
			{"index": 0, "status": 201, "message": map[string]any{"id": "m1"}},
			{"index": 1, "status": 409, "error": map[string]any{"code": CodeLeaseHeld, "error": "a person holds the conversation"}},
			{"index": 2, "status": 409, "error": map[string]any{"code": CodeStaleFencingToken, "error": "stale"}},
			{"index": 3, "status": 429, "error": map[string]any{"code": "TOO_MANY_MESSAGES", "error": "slow down"}},
		}})
	})
	c, _ := m.newTestClient(t, nil)
	items := []BulkMessage{{CreatorID: "cr1", ConversationID: "a", Body: "x"}, {CreatorID: "cr1", ConversationID: "b", Body: "x"},
		{CreatorID: "cr1", ConversationID: "c", Body: "x"}, {CreatorID: "cr1", ConversationID: "d", Body: "x"}}
	results, err := c.Bulk.SendMessages(ctxTimeout(t, 5*time.Second), items, WithIdempotencyKey("batch_2"))
	if err != nil || len(results) != 4 {
		t.Fatalf("results = %+v, %v", results, err)
	}
	var held *LeaseHeldError
	var stale *StaleFencingTokenError
	var limited *RateLimitedError
	if results[0].TypedErr() != nil || !errors.As(results[1].TypedErr(), &held) || !errors.As(results[2].TypedErr(), &stale) ||
		!errors.As(results[3].TypedErr(), &limited) || !IsLeaseRefusal(results[1].TypedErr()) || IsLeaseRefusal(results[3].TypedErr()) {
		t.Fatalf("typed = %v / %v / %v / %v", results[0].TypedErr(), results[1].TypedErr(), results[2].TypedErr(), results[3].TypedErr())
	}
}

func TestAutomationAndIceBreakerWritesDeclareTheirAuthorship(t *testing.T) {
	m := newMockAPI(t)
	var mu sync.Mutex
	var bodies []map[string]any
	record := func(answer map[string]any) http.HandlerFunc {
		return func(w http.ResponseWriter, r *http.Request) {
			var body map[string]any
			_ = json.NewDecoder(r.Body).Decode(&body)
			mu.Lock()
			bodies = append(bodies, body)
			mu.Unlock()
			writeJSON(w, 200, answer)
		}
	}
	m.handle("PUT", "/partner/v1/accounts/cr1/message-automations/NEW_SUBSCRIBER", record(map[string]any{"rule": map[string]any{"trigger": "NEW_SUBSCRIBER", "enabled": true}}))
	m.handle("PUT", "/partner/v1/accounts/cr1/ice-breaker", record(map[string]any{"config": map[string]any{"enabled": true, "body": "hi"}}))
	c, _ := m.newTestClient(t, nil)
	ctx := ctxTimeout(t, 5*time.Second)
	if _, err := c.Automations.Put(ctx, "cr1", "NEW_SUBSCRIBER", AutomationInput{Body: "welcome", Enabled: model.Ptr(true)}); err != nil {
		t.Fatal(err)
	}
	if _, err := c.Automations.PutIceBreaker(ctx, "cr1", model.UpsertIceBreakerRequest{Enabled: true, Body: "hi",
		Authorship: model.Ptr(AuthorshipHumanAuthored), OperatorRef: model.Ptr("crm-op-17")}); err != nil {
		t.Fatal(err)
	}
	if _, err := c.Automations.Put(ctx, "cr1", "NEW_SUBSCRIBER", AutomationInput{Body: "x", Authorship: model.Ptr(AuthorshipHumanAuthored)}); err == nil {
		t.Fatal("an operator authorship without OperatorRef was sent")
	}
	mu.Lock()
	defer mu.Unlock()
	if len(bodies) != 2 || bodies[0]["authorship"] != AuthorshipAIAutomated || bodies[0]["operatorRef"] != nil ||
		bodies[1]["authorship"] != AuthorshipHumanAuthored || bodies[1]["operatorRef"] != "crm-op-17" {
		t.Fatalf("bodies = %v", bodies)
	}
}

func TestBulkItemsDeclareTheirAuthorshipLikeASingleSend(t *testing.T) {
	m := newMockAPI(t)
	var raw []byte
	m.handle("POST", opBulkSendMessages.Path, func(w http.ResponseWriter, r *http.Request) {
		raw, _ = io.ReadAll(r.Body)
		writeJSON(w, 207, map[string]any{"items": []map[string]any{{"index": 0, "status": 201}, {"index": 1, "status": 201}}})
	})
	c, _ := m.newTestClient(t, nil)
	ctx := ctxTimeout(t, 5*time.Second)
	items := []BulkMessage{{CreatorID: "cr1", ConversationID: "a", Body: "x"},
		{CreatorID: "cr1", ConversationID: "b", Body: "y", Authorship: AuthorshipHumanAuthored, OperatorRef: "crm-op-17", ViewOnce: true}}
	if _, err := c.Bulk.SendMessages(ctx, items); err != nil {
		t.Fatal(err)
	}
	var body struct {
		Items []map[string]any `json:"items"`
	}
	if err := json.Unmarshal(raw, &body); err != nil || len(body.Items) != 2 || body.Items[0]["authorship"] != AuthorshipAIAutomated ||
		body.Items[0]["operatorRef"] != nil || body.Items[1]["authorship"] != AuthorshipHumanAuthored ||
		body.Items[1]["operatorRef"] != "crm-op-17" || body.Items[1]["viewOnce"] != true {
		t.Fatalf("items = %s", raw)
	}
	raw = nil
	if _, err := c.Bulk.SendMessages(ctx, []BulkMessage{{CreatorID: "cr1", ConversationID: "a", Body: "x", Authorship: AuthorshipHumanAuthored}}); err == nil || raw != nil {
		t.Fatalf("an operator item without OperatorRef was sent: %v", err)
	}
}
