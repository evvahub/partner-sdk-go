package evvapartner

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"time"
)

// APIError is an error response from the API. Every typed error below wraps one, so
//
//	var apiErr *evvapartner.APIError
//	if errors.As(err, &apiErr) { log.Println(apiErr.RequestID) }
//
// works whatever the concrete type.
type APIError struct {
	// StatusCode is the HTTP status.
	StatusCode int
	// Code is the envelope's machine-readable code (e.g. NOT_FOUND, IDEMPOTENCY_KEY_REUSED, invalid_client).
	Code string
	// Message is the envelope's human-readable `error` (or OAuth `error_description`).
	Message string
	// Details is the envelope's optional `details`, verbatim.
	Details json.RawMessage
	// RequestID identifies the request in the platform's logs: the envelope's requestId, else the X-Request-Id
	// response header, else the id the SDK sent. Quote it when contacting support.
	RequestID string
	// RetryAfter is the server's Retry-After, when it sent one.
	RetryAfter time.Duration
	// Method and Path name the call (the path carries no query string).
	Method string
	Path   string
}

func (e *APIError) Error() string {
	var b strings.Builder
	b.WriteString("evvapartner: ")
	if e.Method != "" {
		b.WriteString(e.Method)
		b.WriteByte(' ')
		b.WriteString(e.Path)
		b.WriteString(": ")
	}
	b.WriteString("HTTP ")
	b.WriteString(strconv.Itoa(e.StatusCode))
	if e.Code != "" {
		b.WriteByte(' ')
		b.WriteString(e.Code)
	}
	if e.Message != "" {
		b.WriteString(": ")
		b.WriteString(e.Message)
	}
	if e.RequestID != "" {
		b.WriteString(" (requestId=")
		b.WriteString(e.RequestID)
		b.WriteByte(')')
	}
	return b.String()
}

// AuthError: 401, or the token endpoint refused the credentials (400/401 with an OAuth error such as
// invalid_client). Retrying with the same credentials will not help.
type AuthError struct{ *APIError }

// Unwrap returns the underlying *APIError.
func (e *AuthError) Unwrap() error { return e.APIError }

// PermissionError: 403 — a scope, grant, consent or policy does not allow the operation.
type PermissionError struct{ *APIError }

// Unwrap returns the underlying *APIError.
func (e *PermissionError) Unwrap() error { return e.APIError }

// NotFoundError: 404. Also what the API answers for a resource the application may not see.
type NotFoundError struct{ *APIError }

// Unwrap returns the underlying *APIError.
func (e *NotFoundError) Unwrap() error { return e.APIError }

// ValidationError: 400 or 422 — the request was malformed. Details usually names the fields.
type ValidationError struct{ *APIError }

// Unwrap returns the underlying *APIError.
func (e *ValidationError) Unwrap() error { return e.APIError }

// ConflictError: 409 — a state conflict (a stale lease, AUTOMATION_PAUSED, a failed expectedLastMessageId).
type ConflictError struct{ *APIError }

// Unwrap returns the underlying *APIError.
func (e *ConflictError) Unwrap() error { return e.APIError }

// IdempotencyConflictError: 409 IDEMPOTENCY_KEY_REUSED (the key was used for a different request) or
// IDEMPOTENCY_IN_PROGRESS (the first request with this key is still running; retried automatically). It is also a
// *ConflictError for errors.As.
type IdempotencyConflictError struct{ *ConflictError }

// Unwrap returns the underlying *ConflictError.
func (e *IdempotencyConflictError) Unwrap() error { return e.ConflictError }

// InProgress reports whether the original request is still running.
func (e *IdempotencyConflictError) InProgress() bool { return e.Code == CodeIdempotencyInProgress }

// CursorExpiredError: 410 CURSOR_EXPIRED — the events cursor is older than the feed's retention. Resync from the API
// and restart the feed from a fresh cursor.
type CursorExpiredError struct{ *APIError }

// Unwrap returns the underlying *APIError.
func (e *CursorExpiredError) Unwrap() error { return e.APIError }

// Webhook endpoints belong to an application's configuration and are managed by agency staff in the Hub; an application
// only RECEIVES deliveries (WebhookVerifier.Handle). Not retried.
type WebhooksMovedError struct{ *APIError }

// Unwrap returns the underlying *APIError.
func (e *WebhooksMovedError) Unwrap() error { return e.APIError }

// RateLimitedError: 429 — RATE_LIMIT_EXCEEDED (the API's request window), TOO_MANY_MESSAGES or COLD_CONTACT_LIMIT_REACHED
// (IsColdContactLimit). RetryAfter says when to try again; the SDK already waited and retried within its RetryPolicy.
type RateLimitedError struct{ *APIError }

// Unwrap returns the underlying *APIError.
func (e *RateLimitedError) Unwrap() error { return e.APIError }

// Send-limit levels of a 429 TOO_MANY_MESSAGES: which limit refused. Never a quota, a count or a key.
const (
	LimitLevelConversation = "conversation" // one side of one thread
	LimitLevelSender       = "sender"       // a staff member's own ceiling
	LimitLevelCreator      = "creator"      // everything sent for the creator, studio included
	LimitLevelApplication  = "application"
	LimitLevelAgency       = "agency"
	LimitLevelPlatform     = "platform" // the agency's fair share of the platform, its throughput or concurrency
)

// Level is details.level of a 429 TOO_MANY_MESSAGES — LimitLevelConversation … LimitLevelPlatform — or "" when the
// answer names none (RATE_LIMIT_EXCEEDED, an older server).
func (e *RateLimitedError) Level() string {
	var d struct {
		Level string `json:"level"`
	}
	if len(e.Details) == 0 || json.Unmarshal(e.Details, &d) != nil {
		return ""
	}
	return d.Level
}

// RetryAfterSec is details.retryAfterSec (the body's copy of Retry-After), or -1 when absent.
func (e *RateLimitedError) RetryAfterSec() int {
	var d struct {
		RetryAfterSec *int `json:"retryAfterSec"`
	}
	if len(e.Details) == 0 || json.Unmarshal(e.Details, &d) != nil || d.RetryAfterSec == nil {
		return -1
	}
	return *d.RetryAfterSec
}

// ContactRefusal reports why BuyerInterestService.OpenConversation refused a first conversation with a buyer: for a
// 409 BUYER_NOT_CONTACTABLE (a *ConflictError; nothing was opened) it returns details.reason —
// BuyerContactRefusalNoRecentInterest, BuyerContactRefusalActivitySharingOff, BuyerContactRefusalBlocked,
// BuyerContactRefusalMuted or BuyerContactRefusalPromotionalOptOut; treat a word you do not know as a refusal — and true.
// For any other error it returns "", false. BuyerInterestSummary.Contact gives the same answer beforehand. The SDK never
// retries the refusal: only BuyerContactRefusalNoRecentInterest can change by itself, with new interest.
func ContactRefusal(err error) (BuyerContactRefusal, bool) {
	var conflict *ConflictError
	if !errors.As(err, &conflict) || conflict.Code != CodeBuyerNotContactable {
		return "", false
	}
	var d struct {
		Reason BuyerContactRefusal `json:"reason"`
	}
	if len(conflict.Details) > 0 {
		_ = json.Unmarshal(conflict.Details, &d)
	}
	return d.Reason, true
}

// IsColdContactLimit reports whether err is a 429 COLD_CONTACT_LIMIT_REACHED (a *RateLimitedError): a first contact by
// BuyerInterestService.OpenConversation reached a daily limit — per creator, across every agency and application, or per
// agency, across its applications; both refill gradually over a day. Nothing was opened; RetryAfter (and
// RetryAfterSec) says when to try again. The SDK never retries it (the operation takes no Idempotency-Key).
func IsColdContactLimit(err error) bool {
	var limited *RateLimitedError
	return errors.As(err, &limited) && limited.Code == CodeColdContactLimitReached
}

// ServerError: 5xx.
type ServerError struct{ *APIError }

// Unwrap returns the underlying *APIError.
func (e *ServerError) Unwrap() error { return e.APIError }

// NetworkError: the request did not produce an HTTP response (DNS, connect, TLS, reset, attempt timeout) or the
// response could not be read. For a mutation sent without an Idempotency-Key the outcome is UNKNOWN.
type NetworkError struct {
	Method    string
	Path      string
	RequestID string
	Err       error
}

func (e *NetworkError) Error() string {
	return fmt.Sprintf("evvapartner: %s %s: network error (requestId=%s): %v", e.Method, e.Path, e.RequestID, e.Err)
}

// Unwrap returns the transport error (errors.Is(err, context.DeadlineExceeded) works through it).
func (e *NetworkError) Unwrap() error { return e.Err }

// ApprovalRequiredError is a 202 APPROVAL_REQUIRED: the call was NOT executed — a human must approve it first. Re-send
// the same call with WithApprovalID(err.ApprovalID) once it is approved — the approval.decided event says when; a
// consumed approval never re-authorises. Returned as an error although the status is 2xx, so a call that did nothing
// can never pass for a success. The TypeScript, Python and PHP SDKs raise an ApprovalRequiredError with the same
// contract.
type ApprovalRequiredError struct {
	*APIError
	ApprovalID string
	// Status (PENDING) and Reason (NO_POLICY | POLICY_REQUIRES_APPROVAL | LIMIT_EXCEEDED) of the request, and when it
	// expires unapproved.
	Status    string
	Reason    string
	ExpiresAt *time.Time
	// IdempotencyKey is the Idempotency-Key the refused call was sent with — read-only, filled by the SDK (also when it
	// generated the key). Re-send under this SAME key with WithIdempotencyKey(err.IdempotencyKey) and
	// WithApprovalID(err.ApprovalID): the approval covers that keyed request, and a fresh key would be a new request.
	IdempotencyKey string
}

func (e *ApprovalRequiredError) Unwrap() error { return e.APIError }

// approvalRequired decodes `202 {code: APPROVAL_REQUIRED, approvalId, …}`; nil for any other 202 body.
func approvalRequired(body []byte, method, path, requestID string) *ApprovalRequiredError {
	var env struct {
		Code       string          `json:"code"`
		Error      string          `json:"error"`
		ApprovalID string          `json:"approvalId"`
		Status     string          `json:"status"`
		Reason     string          `json:"reason"`
		ExpiresAt  *time.Time      `json:"expiresAt"`
		Details    json.RawMessage `json:"details"`
		RequestID  string          `json:"requestId"`
	}
	if json.Unmarshal(body, &env) != nil || env.Code != CodeApprovalRequired || env.ApprovalID == "" {
		return nil
	}
	e := &APIError{StatusCode: http.StatusAccepted, Code: env.Code, Message: firstNonEmpty(env.Error, "approval required"),
		Method: method, Path: path, RequestID: firstNonEmpty(env.RequestID, requestID)}
	if len(env.Details) > 0 && string(env.Details) != "null" {
		e.Details = env.Details
	}
	return &ApprovalRequiredError{APIError: e, ApprovalID: env.ApprovalID, Status: env.Status, Reason: env.Reason, ExpiresAt: env.ExpiresAt}
}

// Retryable reports whether trying the same call again later can succeed: rate limits, server errors, network
// errors and IDEMPOTENCY_IN_PROGRESS. The SDK already retried such errors within its RetryPolicy; this helper is for
// callers scheduling their own retries.
func Retryable(err error) bool {
	var netErr *NetworkError
	if errors.As(err, &netErr) {
		return true
	}
	var apiErr *APIError
	if !errors.As(err, &apiErr) {
		return false
	}
	return retryableStatus(apiErr)
}

func retryableStatus(e *APIError) bool {
	switch e.StatusCode {
	case http.StatusRequestTimeout, http.StatusTooManyRequests, http.StatusInternalServerError,
		http.StatusBadGateway, http.StatusServiceUnavailable, http.StatusGatewayTimeout:
		return true
	case http.StatusConflict:
		return e.Code == CodeIdempotencyInProgress
	}
	return false
}

// maxErrorBodyBytes bounds how much of an error response is read.
const maxErrorBodyBytes = 64 << 10

// newAPIError decodes an error response into the typed error for its status. tokenEndpoint maps 400/401 to AuthError.
func newAPIError(resp *http.Response, body []byte, method, path, sentRequestID string, tokenEndpoint bool) error {
	e := &APIError{StatusCode: resp.StatusCode, Method: method, Path: path}

	var env struct {
		Code             string          `json:"code"`
		Error            json.RawMessage `json:"error"`
		ErrorDescription string          `json:"error_description"`
		Details          json.RawMessage `json:"details"`
		RequestID        string          `json:"requestId"`
	}
	if len(body) > 0 && json.Unmarshal(body, &env) == nil {
		var errText string
		if len(env.Error) > 0 {
			_ = json.Unmarshal(env.Error, &errText) // `error` that is not a string is ignored
		}
		if env.Code != "" {
			e.Code = env.Code
			e.Message = errText
		} else if errText != "" {
			// `error` is the code.
			e.Code = errText
			e.Message = env.ErrorDescription
		}
		if len(env.Details) > 0 && string(env.Details) != "null" {
			e.Details = env.Details
		}
		e.RequestID = env.RequestID
	}
	if e.RequestID == "" {
		e.RequestID = resp.Header.Get(headerRequestID)
	}
	if e.RequestID == "" {
		e.RequestID = sentRequestID
	}
	if e.Message == "" {
		e.Message = http.StatusText(resp.StatusCode)
	}
	e.RetryAfter = parseRetryAfter(resp.Header.Get(headerRetryAfter), time.Now())
	return typedError(e, tokenEndpoint)
}

// typedError wraps an API error in the type its status and code name (the table of the package documentation).
func typedError(e *APIError, tokenEndpoint bool) error {
	switch {
	case tokenEndpoint && (e.StatusCode == http.StatusBadRequest || e.StatusCode == http.StatusUnauthorized):
		return &AuthError{e}
	case e.StatusCode == http.StatusUnauthorized:
		return &AuthError{e}
	case e.StatusCode == http.StatusForbidden:
		return &PermissionError{e}
	case e.StatusCode == http.StatusNotFound:
		return &NotFoundError{e}
	case e.StatusCode == http.StatusConflict:
		return conflictFor(e)
	case e.StatusCode == http.StatusGone && e.Code == CodeCursorExpired:
		return &CursorExpiredError{e}
	case e.StatusCode == http.StatusGone && e.Code == CodeWebhooksMoved:
		return &WebhooksMovedError{e}
	case e.StatusCode == http.StatusBadRequest || e.StatusCode == http.StatusUnprocessableEntity:
		return &ValidationError{e}
	case e.StatusCode == http.StatusTooManyRequests:
		return &RateLimitedError{e}
	case e.StatusCode >= 500:
		return &ServerError{e}
	}
	return e
}

// parseRetryAfter reads delta-seconds or an HTTP-date. Unparseable or past values yield 0.
func parseRetryAfter(v string, now time.Time) time.Duration {
	v = strings.TrimSpace(v)
	if v == "" {
		return 0
	}
	if secs, err := strconv.ParseInt(v, 10, 64); err == nil {
		if secs <= 0 {
			return 0
		}
		const maxSecs = int64(24 * time.Hour / time.Second)
		if secs > maxSecs {
			secs = maxSecs
		}
		return time.Duration(secs) * time.Second
	}
	if t, err := http.ParseTime(v); err == nil {
		if d := t.Sub(now); d > 0 {
			return d
		}
	}
	return 0
}
