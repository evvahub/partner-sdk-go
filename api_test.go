package evvapartner

// These tests hold the GENERATED surface to the generated table: one typed method per operation, each sending exactly
// its method and path (placeholders escaped), the client's idempotency and auth rules, decoding its answer.

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/url"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"go.evvahub.com/partner/model"
)

func apiMethodName(operationID string) string {
	return strings.ToUpper(operationID[:1]) + operationID[1:]
}

func TestEveryOperationOfTheTableHasATypedAPIMethod(t *testing.T) {
	api := reflect.TypeOf(&API{})
	served := 0
	for _, op := range contractOperations {
		if op.Status == StatusServed {
			served++
		}
		if where, ok := apiCoveredElsewhere[op.ID]; ok {
			if strings.HasPrefix(where, "API.") {
				if _, ok := api.MethodByName(apiMethodName(op.ID)); !ok {
					t.Errorf("%s is covered by %s, which does not exist", op.ID, where)
				}
			}
			continue
		}
		m, ok := api.MethodByName(apiMethodName(op.ID))
		if !ok {
			t.Errorf("operation %s (%s %s) has no API method %s", op.ID, op.Method, op.Path, apiMethodName(op.ID))
			continue
		}
		// (receiver, ctx, path params…, [params], [body], opts...)
		if m.Type.NumIn() < 2 || m.Type.In(1) != reflect.TypeOf((*context.Context)(nil)).Elem() || !m.Type.IsVariadic() {
			t.Errorf("%s has an unexpected signature %s", m.Name, m.Type)
		}
	}
	if len(contractOperations) < 200 || served < 200 {
		t.Fatalf("the table went blind: %d operations, %d served", len(contractOperations), served)
	}
	// apiCoveredElsewhere names only table operations.
	for id := range apiCoveredElsewhere {
		found := false
		for _, op := range contractOperations {
			found = found || op.ID == id
		}
		if !found {
			t.Errorf("apiCoveredElsewhere names %s, which is not in the table", id)
		}
	}
}

// argumentsFor builds the arguments of a generated method: path parameters get distinct values that need escaping,
// params pointers stay nil, bodies are zero values of their model type.
func argumentsFor(t *testing.T, m reflect.Method, op contractOperation) (args []reflect.Value, filled string) {
	t.Helper()
	ctx := ctxTimeout(t, 5*time.Second)
	args = []reflect.Value{reflect.ValueOf(ctx)}
	filled = op.Path
	names := placeholderNames(op.Path)
	stringType := reflect.TypeOf("")
	pathArgs := 0
	for i := 2; i < m.Type.NumIn(); i++ {
		in := m.Type.In(i)
		if m.Type.IsVariadic() && i == m.Type.NumIn()-1 {
			break
		}
		switch {
		case pathArgs < len(names) && in == stringType:
			v := "v " + names[pathArgs] + "/1"
			filled = strings.Replace(filled, "{"+names[pathArgs]+"}", url.PathEscape(v), 1)
			args = append(args, reflect.ValueOf(v))
			pathArgs++
		case pathArgs < len(names) && in.Kind() == reflect.Int64:
			filled = strings.Replace(filled, "{"+names[pathArgs]+"}", "7", 1)
			args = append(args, reflect.ValueOf(int64(7)))
			pathArgs++
		default:
			args = append(args, reflect.Zero(in))
		}
	}
	if pathArgs != len(names) {
		t.Fatalf("%s: %d path arguments for %d placeholders", m.Name, pathArgs, len(names))
	}
	return args, filled
}

func placeholderNames(path string) []string {
	var out []string
	for _, part := range strings.Split(path, "/") {
		if strings.HasPrefix(part, "{") && strings.HasSuffix(part, "}") {
			out = append(out, part[1:len(part)-1])
		}
	}
	return out
}

func TestEveryGeneratedMethodSendsItsOperation(t *testing.T) {
	m := newMockAPI(t)
	type seen struct {
		method, path, key, auth, contentType, body string
	}
	var mu sync.Mutex
	var last seen
	m.fallback = func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		mu.Lock()
		last = seen{r.Method, r.URL.EscapedPath(), r.Header.Get(headerIdempotencyKey), r.Header.Get(headerAuthorization),
			r.Header.Get("Content-Type"), string(b)}
		mu.Unlock()
		writeJSON(w, http.StatusOK, map[string]any{})
	}
	c, _ := m.newTestClient(t, nil)
	apiValue := reflect.ValueOf(c.API)
	apiType := apiValue.Type()
	checked := 0
	for _, op := range contractOperations {
		if _, ok := apiCoveredElsewhere[op.ID]; ok {
			continue
		}
		meth, ok := apiType.MethodByName(apiMethodName(op.ID))
		if !ok {
			continue // reported by TestEveryOperationOfTheTableHasATypedAPIMethod
		}
		args, wantPath := argumentsFor(t, meth, op)
		out := apiValue.MethodByName(meth.Name).Call(args)
		if errV := out[len(out)-1]; !errV.IsNil() {
			t.Errorf("%s: %v", op.ID, errV.Interface())
			continue
		}
		mu.Lock()
		got := last
		mu.Unlock()
		if got.method != op.Method || got.path != wantPath {
			t.Errorf("%s sent %s %s, want %s %s", op.ID, got.method, got.path, op.Method, wantPath)
		}
		if !strings.HasPrefix(got.auth, "Bearer evpa_test_") {
			t.Errorf("%s carried Authorization %q", op.ID, got.auth)
		}
		// Parity rule: a key exactly on the mutations whose spec declares Idempotency-Key.
		if wantKey := op.Method != http.MethodGet && op.IdempotencyKey; wantKey != (got.key != "") {
			t.Errorf("%s: Idempotency-Key %q on a %s (declared: %v)", op.ID, got.key, op.Method, op.IdempotencyKey)
		}
		if got.body != "" && (got.contentType != "application/json" || !json.Valid([]byte(got.body))) {
			t.Errorf("%s sent a body %q of type %q", op.ID, got.body, got.contentType)
		}
		if op.Method == http.MethodGet && got.body != "" {
			t.Errorf("%s sent a body on a GET", op.ID)
		}
		checked++
	}
	if checked < 200 {
		t.Fatalf("only %d operations exercised", checked)
	}
	keyed := 0
	for _, op := range contractOperations {
		if op.IdempotencyKey {
			keyed++
		}
	}
	if keyed < 50 {
		t.Fatalf("only %d operations declare Idempotency-Key: the generator lost the header", keyed)
	}
}

func TestOnlyMutationsThatDeclareAnIdempotencyKeyAreRetried(t *testing.T) {
	m := newMockAPI(t)
	var mu sync.Mutex
	calls := map[string]int{}
	keys := map[string][]string{}
	busy := func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		calls[r.URL.Path]++
		keys[r.URL.Path] = append(keys[r.URL.Path], r.Header.Get(headerIdempotencyKey))
		mu.Unlock()
		writeJSON(w, 503, map[string]any{"code": "SERVICE_UNAVAILABLE", "error": "busy"})
	}
	m.handle("PUT", "/partner/v1/accounts/cr1/conversations/cv1/archive", busy)
	m.handle("POST", "/partner/v1/accounts/cr1/conversations/cv1/messages", busy)
	c, _ := m.newTestClient(t, nil)
	ctx := ctxTimeout(t, 5*time.Second)
	// archiveConversation declares no Idempotency-Key: sent once without one, even when the caller offers a key.
	if err := c.API.ArchiveConversation(ctx, "cr1", "cv1", WithIdempotencyKey("mine")); err == nil {
		t.Fatal("503 swallowed")
	}
	// sendMessage declares it: retried under ONE key.
	if _, err := c.API.SendMessage(ctx, "cr1", "cv1", model.SendMessageRequest{Body: model.Value("hi")}); err == nil {
		t.Fatal("503 swallowed")
	}
	mu.Lock()
	defer mu.Unlock()
	archive, send := keys["/partner/v1/accounts/cr1/conversations/cv1/archive"], keys["/partner/v1/accounts/cr1/conversations/cv1/messages"]
	if len(archive) != 1 || archive[0] != "" {
		t.Fatalf("archive attempts/keys = %q", archive)
	}
	if len(send) != 4 || send[0] == "" || send[0] != send[3] {
		t.Fatalf("send attempts/keys = %q", send)
	}
}

func TestGeneratedMethodsEncodeQueryParametersAndDecodeTypedAnswers(t *testing.T) {
	m := newMockAPI(t)
	var query url.Values
	m.handle("GET", "/partner/v1/accounts/cr1/marketplace/listings", func(w http.ResponseWriter, r *http.Request) {
		query = r.URL.Query()
		writeJSON(w, 200, map[string]any{"items": []map[string]any{}, "nextCursor": nil})
	})
	var inboxQuery url.Values
	m.handle("GET", "/partner/v1/accounts/cr1/conversations", func(w http.ResponseWriter, r *http.Request) {
		inboxQuery = r.URL.Query()
		writeJSON(w, 200, map[string]any{"items": []map[string]any{{"id": "cv1", "perspective": "CREATOR", "creator": nil,
			"counterpart":   map[string]any{"label": "Fan", "ref": "f1", "buyerRef": "buyer_3Jq9xW0bT6vLkP2sRz8nYA"},
			"lastMessageAt": nil, "unreadCount": 2, "archived": false, "subscribed": true, "lastMessage": nil}},
			"total": 1, "skip": 0, "take": 20, "nextCursor": nil})
	})
	m.handle("GET", "/partner/v1/accounts/cr1/conversations/cv1/messages/m1/status", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, 200, map[string]any{"messageId": "m1", "senderRole": "CREATOR", "receipt": "read",
			"paid": map[string]any{"priceMinor": "500", "currency": "USD", "blurPreview": true, "unlocked": true, "purchased": true}})
	})
	c, _ := m.newTestClient(t, nil)
	ctx := ctxTimeout(t, 5*time.Second)
	if _, err := c.API.ListMarketplaceListings(ctx, "cr1", &model.ListMarketplaceListingsParams{State: "PUBLISHED", Limit: 20, Cursor: "c1"}); err != nil {
		t.Fatal(err)
	}
	if query.Get("state") != "PUBLISHED" || query.Get("limit") != "20" || query.Get("cursor") != "c1" || len(query) != 3 {
		t.Fatalf("query = %v (zero fields must be left out)", query)
	}
	raw, err := c.API.ListConversations(ctx, "cr1", &model.ListConversationsParams{Take: 25, Sort: "unanswered"})
	if err != nil {
		t.Fatal(err)
	}
	if inboxQuery.Get("take") != "25" || inboxQuery.Get("sort") != "unanswered" || len(inboxQuery) != 2 {
		t.Fatalf("inbox query = %v", inboxQuery)
	}
	// An open union (inbox | chat view) is json.RawMessage; its variants are generated for the caller to decode into.
	var inbox model.ConversationInboxPage
	if err := json.Unmarshal(raw, &inbox); err != nil || len(inbox.Items) != 1 || inbox.Items[0].Counterpart.BuyerRef == nil ||
		*inbox.Items[0].Counterpart.BuyerRef != "buyer_3Jq9xW0bT6vLkP2sRz8nYA" {
		t.Fatalf("inbox = %+v, %v", inbox, err)
	}
	st, err := c.API.GetMessageStatus(ctx, "cr1", "cv1", "m1")
	if err != nil || st.Receipt == nil || *st.Receipt != ReceiptRead || st.Paid == nil || st.Paid.Purchased == nil || !*st.Paid.Purchased {
		t.Fatalf("status = %+v, %v", st, err)
	}
	if MessageStatusWord(st.Receipt, st.Paid) != StatusPurchased {
		t.Fatalf("status word = %q", MessageStatusWord(st.Receipt, st.Paid))
	}
	read := ReceiptRead
	if MessageStatusWord(&read, nil) != ReceiptRead || MessageStatusWord(nil, nil) != "" {
		t.Fatal("status word without a paid facet")
	}
}

func TestConditionalOperationAnswers202UntilApprovedAndResendsWithTheApprovalID(t *testing.T) {
	m := newMockAPI(t)
	var mu sync.Mutex
	var headers []string
	m.handle("DELETE", "/partner/v1/accounts/cr1/content/ct1", func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		headers = append(headers, r.Header.Get(headerApprovalID)+"|"+r.Header.Get(headerIdempotencyKey))
		mu.Unlock()
		if r.Header.Get(headerApprovalID) == "" {
			writeJSON(w, 202, map[string]any{"code": "APPROVAL_REQUIRED", "error": "approval required", "approvalId": "apr_AAAAAAAAAAAAAAAAAAAAAAAA",
				"status": "PENDING", "reason": "POLICY_REQUIRES_APPROVAL", "expiresAt": "2026-12-03T10:00:00.000Z", "requestId": "r1"})
			return
		}
		writeJSON(w, 200, map[string]any{"id": "ct1"})
	})
	c, _ := m.newTestClient(t, nil)
	ctx := ctxTimeout(t, 5*time.Second)
	_, err := c.API.DeleteContent(ctx, "cr1", "ct1", WithIdempotencyKey("del-ct1"))
	var pending *ApprovalRequiredError
	if !errors.As(err, &pending) || pending.ApprovalID != "apr_AAAAAAAAAAAAAAAAAAAAAAAA" || pending.Reason != "POLICY_REQUIRES_APPROVAL" ||
		pending.IdempotencyKey != "del-ct1" {
		t.Fatalf("err = %T %v (idempotency key %q)", err, err, pending.IdempotencyKey)
	}
	out, err := c.API.DeleteContent(ctx, "cr1", "ct1", WithIdempotencyKey(pending.IdempotencyKey), WithApprovalID(pending.ApprovalID))
	if err != nil || out.ID != "ct1" {
		t.Fatalf("approved = %+v, %v", out, err)
	}
	// A GENERATED key is exposed too: the re-send goes under the key the first call carried.
	_, err = c.API.DeleteContent(ctx, "cr1", "ct1")
	if !errors.As(err, &pending) || pending.IdempotencyKey == "" {
		t.Fatalf("generated key not exposed: %T %v", err, err)
	}
	mu.Lock()
	sent := headers[len(headers)-1]
	headers = headers[:2]
	mu.Unlock()
	if sent != "|"+pending.IdempotencyKey {
		t.Fatalf("the error's key %q is not the one sent (%q)", pending.IdempotencyKey, sent)
	}
	mu.Lock()
	defer mu.Unlock()
	// deleteContent REQUIRES an Idempotency-Key (approval-gated): the approved re-send carries the first call's key.
	if !reflect.DeepEqual(headers, []string{"|del-ct1", "apr_AAAAAAAAAAAAAAAAAAAAAAAA|del-ct1"}) {
		t.Fatalf("requests = %v (a 202 is never retried)", headers)
	}
	// The key is never left out of an operation that requires it.
	if _, err := c.API.DeleteContent(ctx, "cr1", "ct1", WithoutIdempotencyKey()); err == nil || len(headers) != 2 {
		t.Fatalf("a required Idempotency-Key was dropped: %v, requests %v", err, headers)
	}
	info := map[string]OperationInfo{}
	for _, op := range Operations() {
		info[op.OperationID] = op
	}
	if !info["deleteContent"].RequiresApproval || info["deleteContent"].ApprovalScope != "operation" || !info["deleteContent"].IdempotencyKeyRequired ||
		info["getContent"].RequiresApproval || info["getContent"].ApprovalScope != "" || len(info["deleteContent"].Scopes) == 0 {
		t.Fatalf("Operations() = %+v / %+v", info["deleteContent"], info["getContent"])
	}
	// Field-level approval: sendMessage needs it only with viewOnce or expiresAt.
	if send := info["sendMessage"]; send.RequiresApproval || send.ApprovalScope != "fields" || !reflect.DeepEqual(send.ApprovalFields, []string{"viewOnce", "expiresAt"}) {
		t.Fatalf("sendMessage = %+v", send)
	}
}

func TestRateLimitedErrorNamesTheRefusingLevel(t *testing.T) {
	m := newMockAPI(t)
	m.handle("POST", "/partner/v1/accounts/cr1/conversations/cv1/messages", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Retry-After", "120")
		writeJSON(w, 429, map[string]any{"code": "TOO_MANY_MESSAGES", "error": "Too many messages",
			"details": map[string]any{"retryAfterSec": 120, "level": "agency"}, "requestId": "r9"})
	})
	c, _ := m.newTestClient(t, nil)
	_, err := c.Messages.SendText(ctxTimeout(t, 5*time.Second), "cr1", "cv1", "hi")
	var limited *RateLimitedError
	if !errors.As(err, &limited) || limited.Code != "TOO_MANY_MESSAGES" || limited.Level() != LimitLevelAgency ||
		limited.RetryAfterSec() != 120 || limited.RetryAfter != 120*time.Second || limited.RequestID != "r9" {
		t.Fatalf("err = %T %+v", err, err)
	}
	// Above MaxRetryAfter (60 s) the SDK does not wait it out itself: one attempt, returned to the caller.
	if n := len(m.recorded()); n != 1 {
		t.Fatalf("requests = %d", n)
	}
	plain := &RateLimitedError{&APIError{StatusCode: 429, Code: "RATE_LIMIT_EXCEEDED"}}
	if plain.Level() != "" || plain.RetryAfterSec() != -1 {
		t.Fatal("a 429 without details")
	}
}

func TestFetchMediaAssetBytesStreamsAndRetriesLikeARead(t *testing.T) {
	m := newMockAPI(t)
	var mu sync.Mutex
	calls := 0
	m.handle("GET", "/partner/v1/accounts/cr1/media/assets/ma1/bytes", func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		calls++
		n := calls
		mu.Unlock()
		if n == 1 {
			writeJSON(w, 503, map[string]any{"code": "SERVICE_UNAVAILABLE", "error": "busy"})
			return
		}
		w.Header().Set("Content-Type", "application/octet-stream")
		_, _ = w.Write([]byte(strings.Repeat("x", 100_000)))
	})
	c, _ := m.newTestClient(t, nil)
	rc, err := c.API.FetchMediaAssetBytes(ctxTimeout(t, 5*time.Second), "cr1", "ma1", "g1")
	if err != nil {
		t.Fatal(err)
	}
	b, err := io.ReadAll(rc)
	_ = rc.Close()
	if err != nil || len(b) != 100_000 || calls != 2 {
		t.Fatalf("read %d bytes, err %v, calls %d", len(b), err, calls)
	}
	if _, err := c.API.FetchMediaAssetBytes(ctxTimeout(t, 5*time.Second), "cr1", "ma1", ""); err == nil {
		t.Fatal("an empty grant was sent")
	}
}

func TestTypedEventDataCoversEveryEventType(t *testing.T) {
	for _, typ := range eventTypes {
		if _, ok := eventDataTypes[typ]; !ok {
			t.Errorf("event type %s has no typed data", typ)
		}
	}
	ev := &Event{EventID: "e1", Type: EventMessageRead, Data: json.RawMessage(`{"conversationId":"cv1","messageIds":["m1","m2"],
		"truncated":false,"readThrough":"2026-12-01T10:00:00.000Z","readAt":"2026-12-01T10:00:01.000Z","buyerRef":"buyer_3Jq9xW0bT6vLkP2sRz8nYA"}`)}
	d, err := ev.TypedData()
	receipt, ok := d.(*ReceiptEventData)
	if err != nil || !ok || receipt.Receipt() != ReceiptRead || len(receipt.MessageIDs) != 2 || ev.BuyerRef() != "buyer_3Jq9xW0bT6vLkP2sRz8nYA" {
		t.Fatalf("typed = %#v, %v", d, err)
	}
	ev = &Event{EventID: "e2", Type: EventPPVPurchased, Data: json.RawMessage(`{"messageId":"m1","conversationId":"cv1","purchasedAt":"2026-12-01T10:00:00.000Z","buyerRef":null}`)}
	if d, err := ev.TypedData(); err != nil || d.(*PPVEventData).MessageID != "m1" || ev.BuyerRef() != "" {
		t.Fatalf("ppv = %#v, %v", d, err)
	}
	var notice Event
	if err := json.Unmarshal([]byte(`{"eventId":"e4","type":"webhook.endpoint_unreachable","creatorId":null,"cursor":"c","data":
		{"endpointId":"we_1","stage":"WARNING","failingSince":"2026-12-02T00:00:00.000Z","hoursUnreachable":6,"disablesAfterHours":72}}`), &notice); err != nil {
		t.Fatal(err)
	}
	if d, err := notice.TypedData(); err != nil || notice.CreatorID != "" || d.(*WebhookEndpointUnreachableData).Stage != "WARNING" ||
		*d.(*WebhookEndpointUnreachableData).DisablesAfterHours != 72 {
		t.Fatalf("notice = %#v, %v", d, err)
	}
	ev = &Event{EventID: "e3", Type: "brand.new_type", Data: json.RawMessage(`{"x":1}`)}
	if d, err := ev.TypedData(); err != nil || d.(map[string]any)["x"] != float64(1) {
		t.Fatalf("unknown type = %#v, %v", d, err)
	}
}
