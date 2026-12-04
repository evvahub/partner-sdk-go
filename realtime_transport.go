package evvapartner

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"time"

	"github.com/coder/websocket"
)

// RealtimeTransport opens realtime connections. The default is WebSocketTransport; the evvawt module provides a
// WebTransport implementation. Both carry the same frames with the same semantics.
type RealtimeTransport interface {
	// Name is "websocket" or "webtransport".
	Name() string
	// Dial opens one connection to endpoint (no query string). header carries non-credential headers only (the
	// User-Agent): the credential travels in the hello frame, never in the URL, a header or a cookie.
	Dial(ctx context.Context, endpoint *url.URL, header http.Header) (RealtimeConn, error)
}

// RealtimeConn carries whole frames, one JSON object each.
type RealtimeConn interface {
	// ReadFrame blocks until a frame arrives. When the server closed the connection it returns a
	// *RealtimeCloseError. Canceling ctx aborts the read and closes the connection.
	ReadFrame(ctx context.Context) ([]byte, error)
	// WriteFrame sends one frame. Safe to call concurrently with ReadFrame, not with itself.
	WriteFrame(ctx context.Context, frame []byte) error
	// Close closes the connection as the client (a normal, retryable close).
	Close() error
}

// RealtimeCloseError reports that the server closed the connection.
type RealtimeCloseError struct {
	// Transport is "websocket" or "webtransport".
	Transport string
	// Code is the transport's numeric close code (RFC 6455 code, or WebTransport session error code).
	Code int
	// Reason is the server's close reason name (CloseUnauthenticated, …) or "" for a code the SDK does not know.
	Reason string
	// Message is the close phrase.
	Message string
}

func (e *RealtimeCloseError) Error() string {
	reason := e.Reason
	if reason == "" {
		reason = "unknown"
	}
	return fmt.Sprintf("evvapartner: realtime %s closed: %d %s %q", e.Transport, e.Code, reason, e.Message)
}

// Retryable mirrors CLOSE_REASON_CONTRACTS: reconnecting with the same inputs can succeed. UNAUTHENTICATED is not
// retryable as such; the realtime client reconnects only after obtaining a new token.
func (e *RealtimeCloseError) Retryable() bool { return !nonRetryableCloseReasons[e.Reason] }

// ── WEBSOCKET ─────────────────────────────────────────────────────────────────────────────────────────────────────

// WebSocketTransport is the default realtime transport: wss://api.<domain>/realtime, one frame per text message.
//
// It uses github.com/coder/websocket — a small, dependency-free, maintained RFC 6455 implementation with
// context-aware reads and writes. It sends no Origin header and, with the SDK's default HTTP client, no cookie:
// the server admits a native client without them and authenticates it by the hello frame alone.
type WebSocketTransport struct {
	// HTTPClient performs the upgrade request. Default: a client without a cookie jar.
	HTTPClient *http.Client
	// MaxFrameBytes bounds one inbound frame. Default 1 MiB (the largest frame a server may be configured to send).
	MaxFrameBytes int64
}

// Name implements RealtimeTransport.
func (t *WebSocketTransport) Name() string { return "websocket" }

// Dial implements RealtimeTransport.
func (t *WebSocketTransport) Dial(ctx context.Context, endpoint *url.URL, header http.Header) (RealtimeConn, error) {
	if endpoint.RawQuery != "" || endpoint.ForceQuery {
		return nil, errors.New("evvapartner: the realtime URL must not carry a query string")
	}
	hc := t.HTTPClient
	if hc == nil {
		hc = &http.Client{}
	}
	if hc.Jar != nil {
		return nil, errors.New("evvapartner: the realtime HTTP client must not have a cookie jar")
	}
	conn, resp, err := websocket.Dial(ctx, endpoint.String(), &websocket.DialOptions{
		HTTPClient:      hc,
		HTTPHeader:      header,
		CompressionMode: websocket.CompressionDisabled,
	})
	if err != nil {
		if resp != nil && resp.StatusCode != http.StatusSwitchingProtocols {
			return nil, NewUpgradeRefusedError("websocket", resp, err)
		}
		return nil, fmt.Errorf("evvapartner: realtime dial: %w", err)
	}
	limit := t.MaxFrameBytes
	if limit <= 0 {
		limit = realtimeMaxServerFrameBytes
	}
	conn.SetReadLimit(limit)
	return &wsConn{c: conn}, nil
}

type wsConn struct{ c *websocket.Conn }

func (w *wsConn) ReadFrame(ctx context.Context) ([]byte, error) {
	typ, data, err := w.c.Read(ctx)
	if err != nil {
		if code := websocket.CloseStatus(err); code != -1 {
			var ce websocket.CloseError
			msg := ""
			if errors.As(err, &ce) {
				msg = ce.Reason
			}
			return nil, &RealtimeCloseError{Transport: "websocket", Code: int(code), Reason: WebSocketCloseReason(int(code)), Message: msg}
		}
		return nil, err
	}
	if typ != websocket.MessageText {
		return nil, errors.New("evvapartner: realtime server sent a binary message")
	}
	return data, nil
}

func (w *wsConn) WriteFrame(ctx context.Context, frame []byte) error {
	return w.c.Write(ctx, websocket.MessageText, frame)
}

func (w *wsConn) Close() error {
	return w.c.Close(websocket.StatusNormalClosure, "")
}

// UpgradeRefusedError: the server answered the realtime upgrade (WebSocket) or CONNECT (WebTransport) with an HTTP
// status instead of a connection — most often 503 with Retry-After when the realtime tier is at capacity. It is ALWAYS
// retryable and NEVER an authentication rejection: the credential travels in the hello frame, which was never sent.
// RealtimeClient.Run waits at least RetryAfter (plus a full jitter over one base step — the shared backoff contract)
// and reconnects with the same resume request; Node's built-in WebSocket hides the status, so the TypeScript SDK treats
// any pre-open failure the same way.
type UpgradeRefusedError struct {
	Transport  string
	StatusCode int
	// RetryAfter is the server's Retry-After (0 when absent).
	RetryAfter time.Duration
	Err        error
}

func (e *UpgradeRefusedError) Error() string {
	msg := fmt.Sprintf("evvapartner: realtime %s upgrade refused: HTTP %d", e.Transport, e.StatusCode)
	if e.RetryAfter > 0 {
		msg += fmt.Sprintf(" (Retry-After %s)", e.RetryAfter)
	}
	return msg
}

// Unwrap returns the transport's error.
func (e *UpgradeRefusedError) Unwrap() error { return e.Err }

// NewUpgradeRefusedError builds the error for an upgrade the server answered with resp (Retry-After read from it). A
// transport implementation (e.g. evvawt) returns it so Run backs off as the server asks.
func NewUpgradeRefusedError(transport string, resp *http.Response, err error) *UpgradeRefusedError {
	e := &UpgradeRefusedError{Transport: transport, Err: err}
	if resp != nil {
		e.StatusCode = resp.StatusCode
		e.RetryAfter = parseRetryAfter(resp.Header.Get(headerRetryAfter), time.Now())
	}
	return e
}

// WebSocketCloseReason maps an RFC 6455 close code to the server's close reason name ("" when unknown).
func WebSocketCloseReason(code int) string { return webSocketCloseReasons[code] }

// WebTransportCloseReason maps a WebTransport session error code (the WTRP close vocabulary) to the server's close
// reason name ("" when unknown).
func WebTransportCloseReason(code uint32) string { return webTransportCloseReasons[code] }
