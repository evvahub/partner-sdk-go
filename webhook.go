package evvapartner

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"
)

// ── STANDARD WEBHOOKS ──────────────────────────────────────────────────────────────────────────────────────
//
// https://www.standardwebhooks.com — every delivery carries
//
//	webhook-id:        the event's eventId — stable across retries and manual replays (the dedup key)
//	webhook-timestamp: unix seconds of this attempt
//	webhook-signature: space-separated "v1,<base64 HMAC-SHA256(key, id + "." + timestamp + "." + body)>"
//
// and the signing secret is "whsec_" + base64(key). During a rotation's overlap EVVA signs with the active AND the
// retired secret (newest first); any signature matching any configured secret verifies. Verify the RAW body bytes —
// re-serialised JSON will not match. Parse refuses a body whose eventId differs from webhook-id
// (ErrWebhookInvalidPayload):
//
// ── DELIVERY SEMANTICS ────────────────────────────────────────────────────────────────────────────────────
//
// The same in every official SDK:
//
//   - AT-LEAST-ONCE. A delivery not answered 2xx is retried — up to 12 attempts within 24 h with exponential backoff
//     and full jitter, a Retry-After on your 429/503 honoured within safe bounds — then dead-lettered;
//     agency staff can replay it. 429, 5xx, timeouts and connection failures are retried; any other status is
//     permanent. Hence Handle answers a duplicate 204 and your own failure 500 (WebhookResponseStatus).
//   - ONE ENDPOINT, ALL CREATORS. An endpoint receives the events of every creator the application is granted
//     ; each envelope names its CreatorID — route on it.
//   - ORDER IS NOT GUARANTEED. Deliveries are concurrent and a retry can land after a later event. Deduplicate on
//     EventID; a receiver that needs strict order reads the durable Event Feed, whose order is deterministic. Never
//     order by OccurredAt alone: it is informational.
//   - ONE EVENT, ONE ID. Give the verifier (WithWebhookDedup) the DedupStore your FeedConsumer/EventStream uses and
//     an event is handled once whichever transport brings it first.
//

// DefaultWebhookTolerance is how far a webhook timestamp may be from the local clock (both directions).
const DefaultWebhookTolerance = 5 * time.Minute

// Webhook verification failures. Errors returned by WebhookVerifier wrap exactly one of them.
var (
	ErrWebhookMissingHeaders   = errors.New("evvapartner: webhook: missing webhook-id, webhook-timestamp or webhook-signature")
	ErrWebhookInvalidTimestamp = errors.New("evvapartner: webhook: invalid timestamp")
	ErrWebhookTimestampTooOld  = errors.New("evvapartner: webhook: timestamp too old")
	ErrWebhookTimestampTooNew  = errors.New("evvapartner: webhook: timestamp too far in the future")
	ErrWebhookInvalidSignature = errors.New("evvapartner: webhook: no matching signature")
	ErrWebhookInvalidSecret    = errors.New("evvapartner: webhook: invalid signing secret")
	// ErrWebhookInvalidPayload: the delivery verified but its body is not JSON or not an event envelope v1. (Parse
	// used to return an unclassified error for it.)
	ErrWebhookInvalidPayload    = errors.New("evvapartner: webhook: invalid payload")
	errWebhookBodyTooLarge      = errors.New("evvapartner: webhook: body too large")
	defaultWebhookMaxBodyBytes  = int64(1 << 20)
	webhookSignatureLengthBytes = sha256.Size
)

// WebhookVerifier verifies Standard Webhooks signatures with one or more secrets (several during a rotation) and,
// through Handle and Handler, deduplicates deliveries on the eventId.
type WebhookVerifier struct {
	keys      [][]byte
	tolerance time.Duration
	now       func() time.Time
	maxBody   int64
	dedup     DedupStore
	dedupTTL  time.Duration
	inFlight  keyedMutex
}

// WebhookOption configures a WebhookVerifier.
type WebhookOption func(*WebhookVerifier)

// WithWebhookTolerance changes the accepted clock difference (default 5 minutes).
func WithWebhookTolerance(d time.Duration) WebhookOption {
	return func(v *WebhookVerifier) { v.tolerance = d }
}

// WithWebhookMaxBody bounds the body Handler reads (default 1 MiB).
func WithWebhookMaxBody(n int64) WebhookOption {
	return func(v *WebhookVerifier) { v.maxBody = n }
}

// WithWebhookDedup makes Handle and Handler skip an eventId the store has seen and mark it after the handler
// succeeded. Pass the DedupStore your FeedConsumer/EventStream uses (a durable, shared one for more than one process);
// ttl <= 0 means DefaultDedupTTL (the feed's retention). Default: an in-memory store per verifier — NOT durable.
func WithWebhookDedup(store DedupStore, ttl time.Duration) WebhookOption {
	return func(v *WebhookVerifier) {
		if store != nil {
			v.dedup = store
		}
		if ttl > 0 {
			v.dedupTTL = ttl
		}
	}
}

// WithWebhookClock sets the clock the timestamp tolerance is measured against (default time.Now; nil keeps it). For
// replaying recorded deliveries — the shared webhook vectors, a captured request in a test — never to widen the
// window in production: use WithWebhookTolerance for real clock skew.
func WithWebhookClock(now func() time.Time) WebhookOption {
	return func(v *WebhookVerifier) {
		if now != nil {
			v.now = now
		}
	}
}

// NewWebhookVerifier builds a verifier. Each secret is "whsec_<base64>" as shown in the Hub (the prefix may be
// omitted). Pass the old and the new secret while rotating.
func NewWebhookVerifier(secrets []string, opts ...WebhookOption) (*WebhookVerifier, error) {
	if len(secrets) == 0 {
		return nil, fmt.Errorf("%w: no secret", ErrWebhookInvalidSecret)
	}
	v := &WebhookVerifier{tolerance: DefaultWebhookTolerance, now: time.Now, maxBody: defaultWebhookMaxBodyBytes,
		dedup: NewMemoryDedupStore(0), dedupTTL: DefaultDedupTTL}
	for _, s := range secrets {
		key, err := decodeWebhookSecret(s)
		if err != nil {
			return nil, err
		}
		v.keys = append(v.keys, key)
	}
	for _, o := range opts {
		o(v)
	}
	return v, nil
}

func decodeWebhookSecret(secret string) ([]byte, error) {
	raw := strings.TrimPrefix(strings.TrimSpace(secret), webhookSecretPrefix)
	key, err := base64.StdEncoding.DecodeString(raw)
	if err != nil {
		return nil, fmt.Errorf("%w: not base64", ErrWebhookInvalidSecret)
	}
	if len(key) < 16 {
		return nil, fmt.Errorf("%w: shorter than 16 bytes", ErrWebhookInvalidSecret)
	}
	return key, nil
}

// webhookTimestampPattern is the timestamp grammar every official SDK shares: after trimming surrounding whitespace,
// 1-12 ASCII digits — no sign (ParseInt alone took "+1"), no fraction, no milliseconds.
var webhookTimestampPattern = regexp.MustCompile(`^[0-9]{1,12}$`)

// Verify checks the signature and the timestamp of one delivery. header is the request's headers; body the raw
// bytes exactly as received.
func (v *WebhookVerifier) Verify(header http.Header, body []byte) error {
	id := header.Get(webhookIDHeader)
	ts := strings.TrimSpace(header.Get(webhookTimestampHeader))
	sigs := header.Get(webhookSignatureHeader)
	if id == "" || ts == "" || sigs == "" {
		return ErrWebhookMissingHeaders
	}
	if !webhookTimestampPattern.MatchString(ts) {
		return ErrWebhookInvalidTimestamp
	}
	sec, err := strconv.ParseInt(ts, 10, 64)
	if err != nil {
		return ErrWebhookInvalidTimestamp
	}
	// The SIGNED content uses the canonical integer (as the Standard Webhooks libraries do), never the header text:
	// "0123" and " 123 " sign as "123" in every SDK.
	ts = strconv.FormatInt(sec, 10)
	sent := time.Unix(sec, 0)
	now := v.now()
	if now.Sub(sent) > v.tolerance {
		return ErrWebhookTimestampTooOld
	}
	if sent.Sub(now) > v.tolerance {
		return ErrWebhookTimestampTooNew
	}
	for _, key := range v.keys {
		expected := webhookMAC(key, id, ts, body)
		for _, candidate := range strings.Fields(sigs) {
			version, encoded, ok := strings.Cut(candidate, ",")
			if !ok || version != webhookSignatureV1 {
				continue
			}
			got, err := base64.StdEncoding.DecodeString(encoded)
			if err != nil || len(got) != webhookSignatureLengthBytes {
				continue
			}
			if hmac.Equal(got, expected) {
				return nil
			}
		}
	}
	return ErrWebhookInvalidSignature
}

// Parse verifies a delivery and decodes its event envelope, whose eventId must equal webhook-id.
func (v *WebhookVerifier) Parse(header http.Header, body []byte) (*Event, error) {
	if err := v.Verify(header, body); err != nil {
		return nil, err
	}
	var ev Event
	if err := json.Unmarshal(body, &ev); err != nil {
		return nil, fmt.Errorf("%w: decoding event: %v", ErrWebhookInvalidPayload, err)
	}
	if err := ev.validate(); err != nil {
		return nil, fmt.Errorf("%w: %v", ErrWebhookInvalidPayload, err)
	}
	if ev.EventID != header.Get(webhookIDHeader) {
		return nil, fmt.Errorf("%w: the envelope eventId differs from webhook-id", ErrWebhookInvalidPayload)
	}
	ev.Source = SourceWebhook
	return &ev, nil
}

// WebhookOutcome is what became of one delivery: handled, duplicate, handler_failed, or a verification reason
// (WebhookFailureReason).
type WebhookOutcome string

// The outcomes of Handle besides the verification reasons.
const (
	WebhookHandled       WebhookOutcome = "handled"
	WebhookDuplicate     WebhookOutcome = "duplicate"
	WebhookHandlerFailed WebhookOutcome = "handler_failed"
)

// Your own unusable secret is a configuration fault on the receiver: 500, so that EVVA retries until it is fixed.
var webhookResponseStatus = map[WebhookOutcome]int{
	WebhookHandled:          http.StatusNoContent,
	WebhookDuplicate:        http.StatusNoContent,
	"missing_headers":       http.StatusUnauthorized,
	"invalid_timestamp":     http.StatusUnauthorized,
	"timestamp_too_old":     http.StatusUnauthorized,
	"timestamp_too_new":     http.StatusUnauthorized,
	"no_matching_signature": http.StatusUnauthorized,
	"invalid_payload":       http.StatusBadRequest,
	"invalid_secret":        http.StatusInternalServerError,
	WebhookHandlerFailed:    http.StatusInternalServerError,
}

// WebhookResponseStatus is the HTTP status to answer for an outcome (500 for one it does not know).
func WebhookResponseStatus(o WebhookOutcome) int {
	if status, ok := webhookResponseStatus[o]; ok {
		return status
	}
	return http.StatusInternalServerError
}

// WebhookStatuses returns a copy of the outcome → status table.
func WebhookStatuses() map[WebhookOutcome]int {
	out := make(map[WebhookOutcome]int, len(webhookResponseStatus))
	for k, v := range webhookResponseStatus {
		out[k] = v
	}
	return out
}

// WebhookFailureReason maps a verification error onto the refusal code every official SDK shares
// (missing_headers, invalid_timestamp, timestamp_too_old, timestamp_too_new, invalid_secret, no_matching_signature,
// invalid_payload); "" for nil or an error that is none of them.
func WebhookFailureReason(err error) WebhookOutcome {
	switch {
	case err == nil:
		return ""
	case errors.Is(err, ErrWebhookMissingHeaders):
		return "missing_headers"
	case errors.Is(err, ErrWebhookInvalidTimestamp):
		return "invalid_timestamp"
	case errors.Is(err, ErrWebhookTimestampTooOld):
		return "timestamp_too_old"
	case errors.Is(err, ErrWebhookTimestampTooNew):
		return "timestamp_too_new"
	case errors.Is(err, ErrWebhookInvalidSecret):
		return "invalid_secret"
	case errors.Is(err, ErrWebhookInvalidSignature):
		return "no_matching_signature"
	case errors.Is(err, ErrWebhookInvalidPayload):
		return "invalid_payload"
	}
	return ""
}

// WebhookResult is what Handle did with one delivery. Answer it with Status (no body is needed).
type WebhookResult struct {
	Status  int
	Outcome WebhookOutcome
	// EventID is the dedup key (webhook-id = eventId) once the delivery verified, else "".
	EventID string
	// Event is the parsed event (handled or duplicate), else nil.
	Event *Event
	// Err is the verification error or the handler's error.
	Err error
	// DedupErr: the dedup record could not be written after the handler succeeded; the event may be handled again.
	DedupErr error
}

func webhookResult(o WebhookOutcome, ev *Event, err error) WebhookResult {
	r := WebhookResult{Status: WebhookResponseStatus(o), Outcome: o, Event: ev, Err: err}
	if ev != nil {
		r.EventID = ev.EventID
	}
	return r
}

// Handle verifies one delivery, decodes it, skips an eventId the DedupStore has seen (WithWebhookDedup), runs handle,
// marks the eventId after handle succeeded, and returns the status to answer. Two deliveries of one event reaching
// this verifier at once run one after the other (the second is then a duplicate); across processes the store
// decides. An unreadable store means "maybe new" (handled, never skipped); a mark that fails leaves the delivery
// handled with DedupErr set. Keep handle short (enqueue into your own durable queue): the answer waits for it.
func (v *WebhookVerifier) Handle(ctx context.Context, header http.Header, body []byte, handle EventHandler) WebhookResult {
	ev, err := v.Parse(header, body)
	if err != nil {
		reason := WebhookFailureReason(err)
		if reason == "" {
			reason = "invalid_payload"
		}
		return webhookResult(reason, nil, err)
	}
	unlock := v.inFlight.lock(ev.EventID)
	defer unlock()
	if seen, err := v.dedup.Seen(ctx, ev.EventID); err == nil && seen {
		return webhookResult(WebhookDuplicate, ev, nil)
	}
	if err := callHandler(ctx, handle, ev); err != nil {
		return webhookResult(WebhookHandlerFailed, ev, err)
	}
	r := webhookResult(WebhookHandled, ev, nil)
	r.DedupErr = v.dedup.Mark(ctx, ev.EventID, v.dedupTTL)
	return r
}

// keyedMutex serialises work per key (one eventId) while different keys run in parallel.
type keyedMutex struct {
	mu    sync.Mutex
	locks map[string]*keyedEntry
}

type keyedEntry struct {
	mu    sync.Mutex
	users int
}

func (k *keyedMutex) lock(key string) (unlock func()) {
	k.mu.Lock()
	if k.locks == nil {
		k.locks = make(map[string]*keyedEntry)
	}
	e := k.locks[key]
	if e == nil {
		e = &keyedEntry{}
		k.locks[key] = e
	}
	e.users++
	k.mu.Unlock()
	e.mu.Lock()
	return func() {
		e.mu.Unlock()
		k.mu.Lock()
		e.users--
		if e.users == 0 {
			delete(k.locks, key)
		}
		k.mu.Unlock()
	}
}

// Handler is a framework-agnostic net/http handler around Handle: it reads the body (bounded) and answers
// WebhookResponseStatus — 204 handled or duplicate; 400 unreadable or undecodable; 401 failed verification; 500 when
// handle returned an error (EVVA retries). Deliveries are at-least-once; Handle deduplicates on Event.EventID.
func (v *WebhookVerifier) Handler(handle EventHandler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			w.Header().Set("Allow", http.MethodPost)
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		body, err := readBounded(r.Body, v.maxBody)
		if err != nil {
			http.Error(w, "unreadable body", http.StatusBadRequest)
			return
		}
		res := v.Handle(r.Context(), r.Header, body, handle)
		if res.Status == http.StatusNoContent {
			w.WriteHeader(res.Status)
			return
		}
		http.Error(w, string(res.Outcome), res.Status)
	})
}

func readBounded(r io.Reader, max int64) ([]byte, error) {
	b, err := io.ReadAll(io.LimitReader(r, max+1))
	if err != nil {
		return nil, err
	}
	if int64(len(b)) > max {
		return nil, errWebhookBodyTooLarge
	}
	return b, nil
}

func webhookMAC(key []byte, id, ts string, body []byte) []byte {
	m := hmac.New(sha256.New, key)
	m.Write([]byte(id))
	m.Write([]byte{'.'})
	m.Write([]byte(ts))
	m.Write([]byte{'.'})
	m.Write(body)
	return m.Sum(nil)
}

// SignWebhook computes the webhook-signature header value for a delivery — for testing your endpoint locally.
func SignWebhook(secret, id string, timestamp time.Time, body []byte) (string, error) {
	key, err := decodeWebhookSecret(secret)
	if err != nil {
		return "", err
	}
	ts := strconv.FormatInt(timestamp.Unix(), 10)
	return webhookSignatureV1 + "," + base64.StdEncoding.EncodeToString(webhookMAC(key, id, ts, body)), nil
}

// WebhookHeaders builds the three Standard Webhooks headers for body — for testing your endpoint locally.
func WebhookHeaders(secret, id string, timestamp time.Time, body []byte) (http.Header, error) {
	sig, err := SignWebhook(secret, id, timestamp, body)
	if err != nil {
		return nil, err
	}
	h := http.Header{}
	h.Set(webhookIDHeader, id)
	h.Set(webhookTimestampHeader, strconv.FormatInt(timestamp.Unix(), 10))
	h.Set(webhookSignatureHeader, sig)
	return h, nil
}
