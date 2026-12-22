package evvapartner

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"
)

// Client is the Partner API client. It is safe for concurrent use; create one per application and share it.
type Client struct {
	baseURL   *url.URL
	httpc     *http.Client
	tokens    TokenSource
	userAgent string
	timeout   time.Duration
	retry     RetryPolicy
	logger    *slog.Logger
	now       func() time.Time
	sleep     func(context.Context, time.Duration) error

	deprecationsWarned sync.Map

	// App is the application itself: identity, scopes, capabilities.
	App *AppService
	// Accounts lists the creators assigned to the application.
	Accounts *AccountsService
	// Conversations reads inboxes, conversation context, and coordinates leases and handoffs.
	Conversations *ConversationsService
	// Messages reads history and sends text and media.
	Messages *MessagesService
	// PaidMessages sends pay-per-view messages.
	PaidMessages *PaidMessagesService
	// Media lists, uploads and fetches media.
	Media *MediaService
	// MassMessages drafts, queues and cancels mass messages.
	MassMessages *MassMessagesService
	// Automations manages message automations and the ice-breaker.
	Automations *AutomationsService
	// Subscribers reads a creator's subscribers and fan lists (read:subscribers).
	Subscribers *SubscribersService
	// BuyerInterest reads which buyers showed interest in a creator and opens a first conversation with one of them
	// (read:buyer_interest).
	BuyerInterest *BuyerInterestService
	// Content manages a creator's posts; Profile the creator's public profile.
	Content *ContentService
	Profile *ProfileService
	// Bulk sends bounded batches.
	Bulk *BulkService
	// Events reads the durable events feed.
	Events *EventsService

	// API calls ANY operation of the Partner API this SDK knows — one typed method per OpenAPI operationId, with the
	// request/response types of package model. The services above are the ergonomic layer (pagers, defaults, uploads,
	// leases) over the same operations.
	API *API
}

// NewClient validates cfg and builds a Client. No network call is made until the first request.
func NewClient(cfg Config) (*Client, error) {
	cfg, err := cfg.withDefaults()
	if err != nil {
		return nil, err
	}
	base, err := parseBaseURL(cfg.BaseURL)
	if err != nil {
		return nil, err
	}
	tokens := cfg.TokenSource
	if tokens == nil {
		cc, err := NewClientCredentialsTokenSource(cfg)
		if err != nil {
			return nil, err
		}
		tokens = cc
	}
	c := &Client{
		baseURL:   base,
		httpc:     cfg.HTTPClient,
		tokens:    tokens,
		userAgent: cfg.userAgent(),
		timeout:   cfg.Timeout,
		retry:     cfg.Retry,
		logger:    cfg.Logger,
		now:       cfg.now,
		sleep:     cfg.sleep,
	}
	c.App = &AppService{c}
	c.Accounts = &AccountsService{c}
	c.Conversations = &ConversationsService{c: c}
	c.Messages = &MessagesService{c}
	c.PaidMessages = &PaidMessagesService{c}
	c.Media = &MediaService{c}
	c.MassMessages = &MassMessagesService{c}
	c.Automations = &AutomationsService{c}
	c.Subscribers = &SubscribersService{c}
	c.BuyerInterest = &BuyerInterestService{c}
	c.Content = &ContentService{c}
	c.Profile = &ProfileService{c}
	c.Bulk = &BulkService{c}
	c.Events = &EventsService{c}
	c.API = &API{c}
	return c, nil
}

// TokenSource returns the client's token source (for example to call Revoke at shutdown).
func (c *Client) TokenSource() TokenSource { return c.tokens }

// BaseURL returns the configured API origin.
func (c *Client) BaseURL() string { return c.baseURL.String() }

func (cfg Config) withDefaults() (Config, error) {
	if cfg.HTTPClient == nil {
		cfg.HTTPClient = &http.Client{
			// No Jar: the SDK must never send or keep cookies. Redirects are not followed for API calls by the
			// default policy below, because a redirect would re-send the Authorization header to another URL.
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		}
	}
	if cfg.Timeout <= 0 {
		cfg.Timeout = 30 * time.Second
	}
	cfg.Retry = cfg.Retry.withDefaults()
	if cfg.Logger == nil {
		cfg.Logger = slog.New(slog.DiscardHandler)
	}
	if cfg.now == nil {
		cfg.now = time.Now
	}
	if cfg.sleep == nil {
		cfg.sleep = sleepCtx
	}
	if cfg.TokenRefreshBefore <= 0 {
		cfg.TokenRefreshBefore = 60 * time.Second
	}
	if cfg.AssertionTTL <= 0 {
		cfg.AssertionTTL = 60 * time.Second
	}
	return cfg, nil
}

func (cfg Config) userAgent() string {
	ua := defaultUserAgent()
	if cfg.UserAgent != "" {
		ua += " " + cfg.UserAgent
	}
	return ua
}

// ── PER-CALL OPTIONS ──────────────────────────────────────────────────────────────────────────────────────────────

// RequestOption adjusts one call.
type RequestOption func(*callOptions)

type callOptions struct {
	idempotencyKey   string
	noIdempotencyKey bool
	headers          http.Header
	maxAttempts      int
	requestID        string
	approvalID       string
	// err: an option that cannot be honoured (a reserved header); the call is refused before anything is sent.
	err error
}

// WithApprovalID re-sends a call a human approved: the ApprovalID of the *ApprovalRequiredError its first attempt
// returned. The same option as the TypeScript `approvalId` and the Python `approval_id=`.
func WithApprovalID(id string) RequestOption {
	return func(o *callOptions) { o.approvalID = id }
}

// WithIdempotencyKey sets the Idempotency-Key of a mutation. Use a key you persisted before the call when a retry may
// come from another process; by default every mutation gets a fresh random key that covers the SDK's own retries.
func WithIdempotencyKey(key string) RequestOption {
	return func(o *callOptions) { o.idempotencyKey = key }
}

// WithoutIdempotencyKey sends a mutation without an Idempotency-Key. Such a call is NEVER retried automatically.
func WithoutIdempotencyKey() RequestOption {
	return func(o *callOptions) { o.noIdempotencyKey = true }
}

// WithHeader adds a request header to one call (X-Creator-Id, for example). The headers the SDK or the HTTP transport
// owns — ReservedHeaders: Authorization, Idempotency-Key, Partner-Approval-Id, X-Request-Id, User-Agent, Accept,
// Content-Type, Content-Length, Transfer-Encoding, Host, Connection, in any letter case — cannot be set this way: the
// call is refused with a *ReservedHeaderError (errors.Is ErrReservedHeader) before anything is sent. Use
// WithIdempotencyKey, WithApprovalID, WithRequestID or Config.UserAgent instead.
func WithHeader(name, value string) RequestOption {
	return func(o *callOptions) {
		if reservedHeaders[http.CanonicalHeaderKey(strings.TrimSpace(name))] {
			if o.err == nil {
				o.err = &ReservedHeaderError{Name: name}
			}
			return
		}
		if o.headers == nil {
			o.headers = http.Header{}
		}
		o.headers.Add(name, value)
	}
}

// ReservedHeaders are the request headers the SDK or the HTTP transport sets itself; WithHeader refuses them.
func ReservedHeaders() []string {
	return []string{"Authorization", "Idempotency-Key", "Partner-Approval-Id", "X-Request-Id", "User-Agent", "Accept",
		"Content-Type", "Content-Length", "Transfer-Encoding", "Host", "Connection"}
}

// ErrReservedHeader is matched (errors.Is) by every *ReservedHeaderError.
var ErrReservedHeader = errors.New("evvapartner: reserved request header")

// ReservedHeaderError refuses a call whose WithHeader names a reserved header (ReservedHeaders): a local usage
// error, nothing was sent.
type ReservedHeaderError struct {
	// Name is the header as the caller wrote it.
	Name string
}

func (e *ReservedHeaderError) Error() string {
	return fmt.Sprintf("evvapartner: %q is a reserved request header and cannot be set with WithHeader (nothing was sent)", e.Name)
}

// Is reports ErrReservedHeader.
func (e *ReservedHeaderError) Is(target error) bool { return target == ErrReservedHeader }

// WithMaxAttempts overrides RetryPolicy.MaxAttempts for one call (1 disables retries).
func WithMaxAttempts(n int) RequestOption {
	return func(o *callOptions) { o.maxAttempts = n }
}

// WithRequestID sets the call's X-Request-Id (1-128 chars of [A-Za-z0-9._-]; anything else is replaced by a random
// UUID) instead of a random one, for example to correlate with your own tracing. Retries reuse it.
func WithRequestID(id string) RequestOption {
	return func(o *callOptions) { o.requestID = id }
}

// reservedHeaders: ReservedHeaders by canonical key.
var reservedHeaders = func() map[string]bool {
	out := map[string]bool{}
	for _, h := range ReservedHeaders() {
		out[http.CanonicalHeaderKey(h)] = true
	}
	return out
}()

// ResponseMeta describes a successful response.
type ResponseMeta struct {
	StatusCode int
	RequestID  string
	// IdempotencyKey is the key the mutation was sent with ("" for reads).
	IdempotencyKey string
	// APIVersion, Deprecation and Sunset echo the PROPOSED versioning headers when present.
	APIVersion  string
	Deprecation string
	Sunset      string
}

// maxResponseBytes bounds a decoded success body.
const maxResponseBytes = 32 << 20

// Do performs an authenticated JSON call against an arbitrary API path — an escape hatch for endpoints this SDK
// version does not wrap yet. body (if not nil) is JSON-encoded; a 2xx JSON response is decoded into out (if not nil).
// The same retry, idempotency and error rules apply as for every typed method.
func (c *Client) Do(ctx context.Context, method, path string, query url.Values, body, out any, opts ...RequestOption) (*ResponseMeta, error) {
	if !strings.HasPrefix(path, "/") {
		return nil, fmt.Errorf("evvapartner: path must start with '/', got %q", path)
	}
	return c.do(ctx, method, path, query, body, out, opts)
}

// call performs operation op (method from the table, path already filled). A mutation whose spec does not declare the
// Idempotency-Key header is sent WITHOUT one and therefore never retried: a key the server does not honour would only
// make a retry look safe when it is not.
//
// An operation whose spec REQUIRES the header (an approval-gated, AI or bulk write) never goes out without one: with
// WithoutIdempotencyKey it is refused before sending (the API would answer 400 IDEMPOTENCY_KEY_REQUIRED).
func (c *Client) call(ctx context.Context, op contractOperation, path string, query url.Values, body, out any, opts []RequestOption) (*ResponseMeta, error) {
	if !op.IdempotencyKey && !isSafeMethod(op.Method) {
		opts = append(append([]RequestOption(nil), opts...), WithoutIdempotencyKey())
	}
	if op.IdempotencyKeyRequired {
		var o callOptions
		for _, opt := range opts {
			opt(&o)
		}
		if o.noIdempotencyKey {
			return nil, fmt.Errorf("evvapartner: %s requires an Idempotency-Key; WithoutIdempotencyKey cannot be used with it", op.ID)
		}
	}
	return c.do(ctx, op.Method, path, query, body, out, opts)
}

func isSafeMethod(method string) bool {
	switch method {
	case http.MethodGet, http.MethodHead, http.MethodOptions:
		return true
	}
	return false
}

// do is the one request loop every API call goes through.
func (c *Client) do(ctx context.Context, method, path string, query url.Values, body, out any, opts []RequestOption) (*ResponseMeta, error) {
	var o callOptions
	for _, opt := range opts {
		opt(&o)
	}
	if o.err != nil {
		return nil, o.err
	}
	policy := c.retry
	if o.maxAttempts > 0 {
		policy.MaxAttempts = o.maxAttempts
	}

	key := ""
	if !isSafeMethod(method) && !o.noIdempotencyKey {
		key = o.idempotencyKey
		if key == "" {
			key = newUUIDv4()
		}
	}
	// A call is repeatable when it is a read, or a mutation the server can recognise as a repeat.
	repeatable := isSafeMethod(method) || key != ""

	var payload []byte
	if body != nil {
		var err error
		payload, err = json.Marshal(body)
		if err != nil {
			return nil, fmt.Errorf("evvapartner: encoding request body: %w", err)
		}
	}
	// `path` is already escaped segment by segment (buildPath); keep that exact encoding on the wire.
	unescaped, err := url.PathUnescape(path)
	if err != nil {
		return nil, fmt.Errorf("evvapartner: invalid path %q: %w", path, err)
	}
	target := *c.baseURL
	target.Path = c.baseURL.Path + unescaped
	target.RawPath = c.baseURL.EscapedPath() + path
	if len(query) > 0 {
		target.RawQuery = query.Encode()
	}

	requestID := o.requestID
	if requestID == "" || !requestIDPattern.MatchString(requestID) {
		requestID = newUUIDv4()
	}
	reauthenticated := false
	var lastErr error
	for attempt := 1; ; attempt++ {
		tok, err := c.tokens.Token(ctx)
		if err != nil {
			return nil, err
		}
		meta, err := c.attempt(ctx, method, path, &target, payload, out, tok.AccessToken, key, requestID, o.approvalID, o.headers)
		if err == nil {
			return meta, nil
		}
		lastErr = err

		// A 401 means the token was not accepted — the request was not processed, whatever its method. Drop the
		// token and try once more with a new one; a second 401 is a real authentication failure.
		var authErr *AuthError
		if errors.As(err, &authErr) && authErr.StatusCode == http.StatusUnauthorized && !reauthenticated {
			reauthenticated = true
			c.tokens.Invalidate(tok.AccessToken)
			c.logger.Info("evvapartner: access token refused, re-authenticating", slog.String("requestId", requestID))
			attempt-- // the re-authentication does not consume a retry
			continue
		}

		if ctx.Err() != nil || !repeatable || attempt >= policy.MaxAttempts || !Retryable(err) {
			return nil, err
		}
		retryAfter := retryAfterOf(err)
		if retryAfter > policy.MaxRetryAfter {
			return nil, err
		}
		delay := policy.retryDelay(attempt, retryAfter)
		c.logger.Debug("evvapartner: retrying", slog.String("method", method), slog.String("path", path),
			slog.Int("attempt", attempt), slog.Duration("delay", delay), slog.String("requestId", requestID))
		if err := c.sleep(ctx, delay); err != nil {
			return nil, errors.Join(lastErr, err)
		}
	}
}

// streamSink, passed as `out`, receives a 2xx response body unread instead of having it decoded as JSON (the byte
// routes, e.g. fetchMediaAssetBytes). The caller closes Body. The attempt timeout does not apply to the stream — the
// call's context does.
type streamSink struct {
	Body   io.ReadCloser
	Header http.Header
}

// cancelOnClose releases the attempt's context when the streamed body is closed.
type cancelOnClose struct {
	io.ReadCloser
	cancel context.CancelFunc
}

func (c *cancelOnClose) Close() error {
	err := c.ReadCloser.Close()
	c.cancel()
	return err
}

func (c *Client) attempt(ctx context.Context, method, path string, target *url.URL, payload []byte, out any, token, key, requestID, approvalID string, extra http.Header) (*ResponseMeta, error) {
	sink, streaming := out.(*streamSink)
	var attemptCtx context.Context
	var cancel context.CancelFunc
	if streaming {
		attemptCtx, cancel = context.WithCancel(ctx)
	} else {
		attemptCtx, cancel = context.WithTimeout(ctx, c.timeout)
	}
	handedOver := false // the streamed body (and the context's cancel) belong to the caller once handed over
	defer func() {
		if !handedOver {
			cancel()
		}
	}()
	var reqBody io.Reader
	if payload != nil {
		reqBody = bytes.NewReader(payload)
	}
	req, err := http.NewRequestWithContext(attemptCtx, method, target.String(), reqBody)
	if err != nil {
		return nil, fmt.Errorf("evvapartner: building request: %w", err)
	}
	for name, values := range extra {
		if reservedHeaders[http.CanonicalHeaderKey(name)] {
			continue
		}
		for _, v := range values {
			req.Header.Add(name, v)
		}
	}
	req.Header.Set(headerAuthorization, "Bearer "+token)
	if streaming {
		req.Header.Set("Accept", "*/*")
	} else {
		req.Header.Set("Accept", "application/json")
	}
	req.Header.Set(headerUserAgent, c.userAgent)
	req.Header.Set(headerRequestID, requestID)
	if payload != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if key != "" {
		req.Header.Set(headerIdempotencyKey, key)
	}
	if approvalID != "" {
		req.Header.Set(headerApprovalID, approvalID)
	}

	resp, err := c.httpc.Do(req)
	if err != nil {
		return nil, &NetworkError{Method: method, Path: path, RequestID: requestID, Err: err}
	}
	defer func() {
		if !handedOver {
			resp.Body.Close()
		}
	}()

	meta := &ResponseMeta{
		StatusCode:     resp.StatusCode,
		RequestID:      firstNonEmpty(resp.Header.Get(headerRequestID), requestID),
		IdempotencyKey: key,
		APIVersion:     resp.Header.Get(headerAPIVersion),
		Deprecation:    resp.Header.Get(headerDeprecation),
		Sunset:         resp.Header.Get(headerSunset),
	}
	if resp.StatusCode/100 != 2 {
		errBody, readErr := io.ReadAll(io.LimitReader(resp.Body, maxErrorBodyBytes))
		if readErr != nil && len(errBody) == 0 {
			return nil, &NetworkError{Method: method, Path: path, RequestID: requestID, Err: readErr}
		}
		return nil, newAPIError(resp, errBody, method, path, requestID, false)
	}
	if resp.StatusCode == http.StatusAccepted {
		// Return it as an error — never as a success — and never retry it (Retryable is false for it). Any other 202 body is
		// an ordinary success.
		accepted, readErr := io.ReadAll(io.LimitReader(resp.Body, maxResponseBytes))
		if readErr != nil {
			return nil, &NetworkError{Method: method, Path: path, RequestID: meta.RequestID, Err: readErr}
		}
		if pending := approvalRequired(accepted, method, path, meta.RequestID); pending != nil {
			pending.IdempotencyKey = key
			return nil, pending
		}
		if streaming {
			sink.Body, sink.Header = io.NopCloser(bytes.NewReader(accepted)), resp.Header.Clone()
			return meta, nil
		}
		if out != nil && len(bytes.TrimSpace(accepted)) > 0 {
			if err := json.Unmarshal(accepted, out); err != nil {
				return nil, &NetworkError{Method: method, Path: path, RequestID: meta.RequestID, Err: fmt.Errorf("decoding response: %w", err)}
			}
		}
		return meta, nil
	}
	// Deprecation (RFC 9745) / Sunset (RFC 8594) on a deprecated operation — warned once per operation, as in the
	// TypeScript and Python SDKs.
	if meta.Deprecation != "" {
		if _, warned := c.deprecationsWarned.LoadOrStore(method+" "+path, true); !warned {
			c.logger.Warn("evvapartner: the API marked an endpoint deprecated", slog.String("method", method), slog.String("path", path),
				slog.String("deprecation", meta.Deprecation), slog.String("sunset", meta.Sunset))
		}
	}
	if streaming {
		sink.Body, sink.Header, handedOver = &cancelOnClose{ReadCloser: resp.Body, cancel: cancel}, resp.Header.Clone(), true
		return meta, nil
	}
	if out == nil || resp.StatusCode == http.StatusNoContent || method == http.MethodHead {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, maxResponseBytes))
		return meta, nil
	}
	dec := json.NewDecoder(io.LimitReader(resp.Body, maxResponseBytes))
	if err := dec.Decode(out); err != nil {
		if errors.Is(err, io.EOF) {
			return meta, nil // an empty 2xx body leaves out untouched
		}
		return nil, &NetworkError{Method: method, Path: path, RequestID: meta.RequestID, Err: fmt.Errorf("decoding response: %w", err)}
	}
	return meta, nil
}

func firstNonEmpty(values ...string) string {
	for _, v := range values {
		if v != "" {
			return v
		}
	}
	return ""
}
