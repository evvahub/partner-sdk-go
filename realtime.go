package evvapartner

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/url"
	"regexp"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// RealtimeConfig configures a RealtimeClient.
type RealtimeConfig struct {
	// URL is the realtime endpoint. Default: the client's BaseURL with wss:// (ws:// for loopback http) and the path
	// /realtime. It must not carry a query string.
	URL string
	// ApplicationID names the application channel `partner:application:<id>` (PROPOSED). Default: read once from
	// App.Me.
	ApplicationID string
	// Channels overrides the subscription set (advanced).
	Channels []string
	// Handler handles each event. The event is acknowledged to the server only after Handler returned.
	Handler EventHandler
	// OnGap is told whenever events may have been missed (a refused resume, a sequence gap, a handler that kept
	// failing, …). Realtime alone is NOT durable: pair it with the durable feed — EventStream does exactly that.
	OnGap func(ctx context.Context, gap Gap)
	// OnStateChange observes connection state (optional).
	OnStateChange func(state RealtimeState, err error)
	// Dedup skips events already handled. Default: a NON-durable MemoryDedupStore.
	Dedup DedupStore
	// DedupTTL is how long handled ids are remembered. Default DefaultDedupTTL.
	DedupTTL time.Duration
	// Transport defaults to WebSocketTransport. See the evvawt module for WebTransport.
	Transport RealtimeTransport

	// HeartbeatInterval: after this long with nothing received, a ping is sent. Default 25s.
	HeartbeatInterval time.Duration
	// HeartbeatTimeout: a ping unanswered (and nothing else received) for this long declares the connection dead.
	// Default 10s.
	HeartbeatTimeout time.Duration
	// HandshakeTimeout bounds dial + hello/welcome + subscribe. Default 10s.
	HandshakeTimeout time.Duration
	// ReconnectBaseDelay and ReconnectMaxDelay shape the full-jitter reconnect backoff. Defaults 500ms and 30s.
	ReconnectBaseDelay time.Duration
	ReconnectMaxDelay  time.Duration
	// MaxHandlerAttempts is how many times one event is tried before it is reported as a gap and acknowledged
	// (the durable feed then owns it). Default 3.
	MaxHandlerAttempts int
	// ShutdownGrace is how long an in-flight handler may keep running after Run's context is canceled. Default 30s.
	ShutdownGrace time.Duration

	dispatcher *dispatcher
	gate       *catchUpGate
}

// RealtimeState is the connection state reported to OnStateChange.
type RealtimeState string

const (
	RealtimeConnecting   RealtimeState = "connecting"
	RealtimeConnected    RealtimeState = "connected"
	RealtimeReconnecting RealtimeState = "reconnecting"
	RealtimeStopped      RealtimeState = "stopped"
)

// GapReason says why events may have been missed.
type GapReason string

const (
	// GapResumeRefused: the server did not accept the resume token (expired after ~60 s, another process, a restart).
	// Nothing was replayed; every channel starts from now.
	GapResumeRefused GapReason = "resume_refused"
	// GapResumeUnvouched: the resume was accepted, but the server's record did not cover this channel.
	GapResumeUnvouched GapReason = "resume_unvouched"
	// GapResumeRejected: RESUME_REJECTED for a channel — the retained window no longer reaches the cursor.
	GapResumeRejected GapReason = "resume_rejected"
	// GapSequence: a sequence number was skipped.
	GapSequence GapReason = "sequence_gap"
	// GapStreamRestart: the channel's sequence started over.
	GapStreamRestart GapReason = "stream_restart"
	// GapHandlerFailed: the handler failed MaxHandlerAttempts times; the event was acknowledged without effect.
	GapHandlerFailed GapReason = "handler_failed"
	// GapUndecodable: an event payload could not be decoded as an event envelope.
	GapUndecodable GapReason = "undecodable_event"
	// GapSubscriptionRevoked: the server dropped a held channel after re-checking its grant. Reported at once; ONE
	// re-subscribe follows, paced by the channel's drops on this connection (1 s, 2 s, 4 s … 30 s).
	GapSubscriptionRevoked GapReason = "subscription_revoked"
	// GapSubscriptionRestored: the re-subscribe after a revocation was granted; what happened in between is re-read.
	GapSubscriptionRestored GapReason = "subscription_restored"
	// GapSubscriptionDenied: a channel was denied (at subscribe or on that re-subscribe); it is not asked again on this
	// connection. When EVERY channel is denied, Run returns *SubscriptionDeniedError (EventStream carries on with the
	// feed).
	GapSubscriptionDenied GapReason = "subscription_denied"
)

// Gap describes a possible loss on the realtime path.
type Gap struct {
	Reason  GapReason
	Channel string
	EventID string
	Detail  string
}

// RealtimeError is an `error` frame from the server.
type RealtimeError struct {
	Code   string
	Detail string
	// RetryAfter is the server's retryAfterSeconds, sent with SUBSCRIPTION_LIMIT_EXCEEDED when the application already
	// holds its maximum number of concurrent connections (0 when absent). Run waits at least this long before it
	// reconnects with the same resume request.
	RetryAfter time.Duration
}

func (e *RealtimeError) Error() string {
	return fmt.Sprintf("evvapartner: realtime error %s: %s", e.Code, e.Detail)
}

// SubscriptionDeniedError: the server denied channels. Denial is deliberately indistinguishable from "no such
// channel": check the application id, its scopes and grants.
type SubscriptionDeniedError struct{ Channels []string }

func (e *SubscriptionDeniedError) Error() string {
	return "evvapartner: realtime subscription denied: " + strings.Join(e.Channels, ", ")
}

// RealtimeClient keeps one realtime connection open: hello → welcome → subscribe → events, a heartbeat, reconnects with
// full-jitter backoff, resume with the previous connection's token and per-channel cursors, and token renewal before
// every reconnect. Each event is acknowledged only AFTER the handler returned.
//
// Realtime delivery is at-most-once beyond the server's short resume window (about 60 s / 256 frames): it is a
// latency path, not a durable one. Every possible loss is reported to OnGap. Use EventStream to have gaps filled from
// the durable feed automatically.
type RealtimeClient struct {
	c         *Client
	cfg       RealtimeConfig
	transport RealtimeTransport
	endpoint  *url.URL
	disp      *dispatcher
	logger    *slog.Logger
	ids       frameIDs
	running   atomic.Bool

	// Connection-spanning state, owned by the Run goroutine.
	channels []string
	wanted   map[string]bool
	lastSeq  map[string]int64
	// lastCursor is the feed `cursor` of the last event handled per channel (item 21, asyncapi 1.3.0): sent in the
	// resume so the server replays the application channel from the durable journal — no feed catch-up needed.
	lastCursor  map[string]string
	resumeToken string
	lastToken   string
}

// NewRealtimeClient validates cfg and builds a realtime client. Nothing is dialled until Run.
func (c *Client) NewRealtimeClient(cfg RealtimeConfig) (*RealtimeClient, error) {
	if cfg.Handler == nil && cfg.dispatcher == nil {
		return nil, errors.New("evvapartner: RealtimeConfig.Handler is required")
	}
	if cfg.HeartbeatInterval <= 0 {
		cfg.HeartbeatInterval = 25 * time.Second
	}
	if cfg.HeartbeatTimeout <= 0 {
		cfg.HeartbeatTimeout = 10 * time.Second
	}
	if cfg.HandshakeTimeout <= 0 {
		cfg.HandshakeTimeout = 10 * time.Second
	}
	if cfg.ReconnectBaseDelay <= 0 {
		cfg.ReconnectBaseDelay = 500 * time.Millisecond
	}
	if cfg.ReconnectMaxDelay <= 0 {
		cfg.ReconnectMaxDelay = 30 * time.Second
	}
	if cfg.MaxHandlerAttempts <= 0 {
		cfg.MaxHandlerAttempts = 3
	}
	if cfg.ShutdownGrace <= 0 {
		cfg.ShutdownGrace = 30 * time.Second
	}
	transport := cfg.Transport
	if transport == nil {
		transport = &WebSocketTransport{}
	}
	endpoint, err := realtimeEndpoint(c.baseURL, cfg.URL)
	if err != nil {
		return nil, err
	}
	for _, ch := range cfg.Channels {
		if !isChannelRef(ch) {
			return nil, fmt.Errorf("evvapartner: invalid realtime channel %q", ch)
		}
	}
	disp := cfg.dispatcher
	if disp == nil {
		disp = newDispatcher(cfg.Handler, cfg.Dedup, cfg.DedupTTL, c.logger)
	}
	return &RealtimeClient{
		c: c, cfg: cfg, transport: transport, endpoint: endpoint, disp: disp, logger: c.logger,
		lastSeq: map[string]int64{}, lastCursor: map[string]string{},
	}, nil
}

func realtimeEndpoint(base *url.URL, override string) (*url.URL, error) {
	var u *url.URL
	if override != "" {
		parsed, err := url.Parse(override)
		if err != nil {
			return nil, fmt.Errorf("evvapartner: invalid realtime URL: %w", err)
		}
		u = parsed
	} else {
		cp := *base
		switch cp.Scheme {
		case "https":
			cp.Scheme = "wss"
		case "http":
			cp.Scheme = "ws"
		}
		cp.Path = strings.TrimRight(cp.Path, "/") + realtimePath
		cp.RawPath = ""
		u = &cp
	}
	if u.RawQuery != "" || u.ForceQuery || u.Fragment != "" {
		return nil, errors.New("evvapartner: the realtime URL must not carry a query string or fragment")
	}
	switch u.Scheme {
	case "wss", "https":
	case "ws", "http":
		if !isLoopbackHost(u.Hostname()) {
			return nil, errors.New("evvapartner: the realtime URL must use wss (plain ws is allowed for loopback only)")
		}
	default:
		return nil, fmt.Errorf("evvapartner: unsupported realtime URL scheme %q", u.Scheme)
	}
	return u, nil
}

// terminalError stops Run: retrying cannot succeed with the same configuration.
type terminalError struct{ err error }

func (e *terminalError) Error() string { return e.err.Error() }
func (e *terminalError) Unwrap() error { return e.err }

// authRejected: the server refused the credential (UNAUTHENTICATED / SESSION_REVOKED / close 4401). A new token may
// succeed; the same one will not.
type authRejected struct{ err error }

func (e *authRejected) Error() string { return e.err.Error() }
func (e *authRejected) Unwrap() error { return e.err }

var errHeartbeatTimeout = errors.New("evvapartner: realtime heartbeat timed out")

// stableConnection is how long a connection must have lived for the reconnect backoff to start over.
const stableConnection = 30 * time.Second

// maxConsecutiveAuthRejections: after UNAUTHENTICATED / SESSION_REVOKED / close 4401 the client reconnects exactly ONCE
// with a freshly issued token; a second consecutive rejection is fatal (Run returns it). A connection that then lived
// stableConnection resets the count.
const maxConsecutiveAuthRejections = 1

// Run connects and keeps the connection alive until ctx is canceled (then it returns nil after the in-flight handler
// finished) or a non-retryable error occurs: credentials refused by the token endpoint, EVERY channel denied
// (*SubscriptionDeniedError), an unsupported protocol version, a protocol violation, or repeated authentication
// rejections.
func (r *RealtimeClient) Run(ctx context.Context) error {
	if !r.running.CompareAndSwap(false, true) {
		return errors.New("evvapartner: RealtimeClient.Run is already running")
	}
	defer r.running.Store(false)

	if err := r.resolveChannels(ctx); err != nil {
		if ctx.Err() != nil {
			return nil
		}
		r.setState(RealtimeStopped, err)
		return err
	}

	failures, authRejections := 0, 0
	for {
		r.setState(RealtimeConnecting, nil)
		started := time.Now()
		err := r.connect(ctx)
		if ctx.Err() != nil {
			r.setState(RealtimeStopped, nil)
			return nil
		}
		stable := time.Since(started) >= stableConnection
		if stable {
			failures, authRejections = 0, 0
		}

		var term *terminalError
		var rejected *authRejected
		var closed *RealtimeCloseError
		switch {
		case errors.As(err, &term):
			r.setState(RealtimeStopped, term.err)
			return term.err
		case errors.As(err, &rejected) || (errors.As(err, &closed) && closed.Reason == CloseUnauthenticated):
			authRejections++
			r.c.tokens.Invalidate(r.lastToken)
			if authRejections > maxConsecutiveAuthRejections {
				r.setState(RealtimeStopped, err)
				return err
			}
		case errors.As(err, &closed) && !closed.Retryable():
			r.setState(RealtimeStopped, err)
			return err
		}

		failures++
		delay := fullJitter(failures, r.cfg.ReconnectBaseDelay, r.cfg.ReconnectMaxDelay)
		var refused *UpgradeRefusedError
		if errors.As(err, &refused) && refused.RetryAfter > 0 {
			floor := refused.RetryAfter + fullJitter(1, r.cfg.ReconnectBaseDelay, r.cfg.ReconnectBaseDelay)
			if floor > delay {
				delay = floor
			}
		}
		// A hello refused with SUBSCRIPTION_LIMIT_EXCEEDED: its retryAfterSeconds is the same floor.
		var limited *RealtimeError
		if errors.As(err, &limited) && limited.RetryAfter > 0 {
			floor := limited.RetryAfter + fullJitter(1, r.cfg.ReconnectBaseDelay, r.cfg.ReconnectBaseDelay)
			if floor > delay {
				delay = floor
			}
		}
		r.logger.Info("evvapartner: realtime disconnected; reconnecting", slog.String("error", errString(err)), slog.Duration("delay", delay))
		r.setState(RealtimeReconnecting, err)
		if sleepCtx(ctx, delay) != nil {
			r.setState(RealtimeStopped, nil)
			return nil
		}
	}
}

func errString(err error) string {
	if err == nil {
		return ""
	}
	return err.Error()
}

func (r *RealtimeClient) setState(s RealtimeState, err error) {
	if r.cfg.OnStateChange != nil {
		r.cfg.OnStateChange(s, err)
	}
}

// resolveChannels: without RealtimeConfig.ApplicationID the channel is derived from getApplicationMe (application.id).
func (r *RealtimeClient) resolveChannels(ctx context.Context) error {
	if r.channels != nil {
		return nil
	}
	channels := append([]string(nil), r.cfg.Channels...)
	if len(channels) == 0 {
		appID := r.cfg.ApplicationID
		if appID == "" {
			app, err := r.c.App.Me(ctx)
			if err != nil {
				return fmt.Errorf("evvapartner: resolving the application id for the realtime channel (set RealtimeConfig.ApplicationID to skip): %w", err)
			}
			appID = app.ID
		}
		if appID == "" {
			return errors.New("evvapartner: no application id for the realtime channel")
		}
		ch := ApplicationChannel(appID)
		if !isChannelRef(ch) {
			return fmt.Errorf("evvapartner: application id %q is not a CUID or UUID, so %q is not a valid channel (the OAuth client_id is not the application id)", appID, ch)
		}
		channels = []string{ch}
	}
	r.channels = channels
	r.wanted = make(map[string]bool, len(channels))
	for _, ch := range channels {
		r.wanted[ch] = true
	}
	return nil
}

// gap reports a possible loss.
func (r *RealtimeClient) gap(ctx context.Context, g Gap) {
	r.logger.Warn("evvapartner: realtime gap", slog.String("reason", string(g.Reason)), slog.String("channel", g.Channel),
		slog.String("eventId", g.EventID), slog.String("detail", g.Detail))
	if r.cfg.OnGap != nil {
		r.cfg.OnGap(ctx, g)
	}
}

// ── ONE CONNECTION ────────────────────────────────────────────────────────────────────────────────────────────────

type rtSession struct {
	conn    RealtimeConn
	ids     *frameIDs
	frames  chan []byte
	readErr chan error
	pending []*frame
	writeMu sync.Mutex
	invalid int

	// Per-connection subscription state (the browser client's rules): channels denied on this connection, the
	// SUBSCRIPTION_REVOKED drops per channel, the one paced re-subscribe each drop earns, and the channels whose
	// re-grant owes a GapSubscriptionRestored.
	denied          map[string]bool
	revocations     map[string]int
	resubscribeAt   map[string]time.Time
	awaitingRegrant map[string]bool
}

var errRecvTimeout = errors.New("evvapartner: realtime receive timeout")

const (
	realtimeWriteTimeout     = 10 * time.Second
	maxInvalidFramesInARow   = 16
	realtimeInboundQueueSize = 64
)

func (s *rtSession) send(ctx context.Context, typ string, channel *string, seq *int64, payload any) (string, error) {
	id := s.ids.next()
	b, err := buildClientFrame(typ, id, channel, seq, payload, time.Now())
	if err != nil {
		return "", err
	}
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	// Detached from cancellation, bounded by a timeout: the acknowledgement of a handler that finished during a
	// shutdown must still go out.
	wctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), realtimeWriteTimeout)
	defer cancel()
	return id, s.conn.WriteFrame(wctx, b)
}

// recv returns the next valid server frame, waiting at most timeout (0: no limit).
func (s *rtSession) recv(ctx context.Context, timeout time.Duration) (*frame, error) {
	if len(s.pending) > 0 {
		f := s.pending[0]
		s.pending = s.pending[1:]
		return f, nil
	}
	var tc <-chan time.Time
	if timeout > 0 {
		t := time.NewTimer(timeout)
		defer t.Stop()
		tc = t.C
	}
	for {
		select {
		case b, ok := <-s.frames:
			if !ok {
				return nil, <-s.readErr
			}
			f, err := parseServerFrame(b)
			if err != nil {
				s.invalid++
				if s.invalid >= maxInvalidFramesInARow {
					return nil, fmt.Errorf("evvapartner: realtime server sent %d invalid frames in a row: %w", s.invalid, err)
				}
				continue
			}
			s.invalid = 0
			return f, nil
		case <-tc:
			return nil, errRecvTimeout
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
}

// await returns the response echoing frameID. Other frames that arrive first are kept, in order, for recv.
func (s *rtSession) await(ctx context.Context, frameID string, timeout time.Duration) (*frame, error) {
	deadline := time.Now().Add(timeout)
	var held []*frame
	defer func() { s.pending = append(s.pending, held...) }() // older frames first
	for {
		left := time.Until(deadline)
		if left <= 0 {
			return nil, errRecvTimeout
		}
		f, err := s.recvFresh(ctx, left)
		if err != nil {
			return nil, err
		}
		if f.FrameID == frameID && f.Type != frameEvent {
			return f, nil
		}
		held = append(held, f)
	}
}

// recvFresh is recv without the pending queue (used by await, which re-queues what it skips).
func (s *rtSession) recvFresh(ctx context.Context, timeout time.Duration) (*frame, error) {
	saved := s.pending
	s.pending = nil
	defer func() { s.pending = saved }()
	return s.recv(ctx, timeout)
}

func (r *RealtimeClient) connect(ctx context.Context) error {
	tok, err := r.c.tokens.Token(ctx)
	if err != nil {
		var authErr *AuthError
		if errors.As(err, &authErr) {
			return &terminalError{err} // the token endpoint refused the credentials
		}
		return err
	}
	r.lastToken = tok.AccessToken

	dialCtx, cancelDial := context.WithTimeout(ctx, r.cfg.HandshakeTimeout)
	conn, err := r.transport.Dial(dialCtx, r.endpoint, http.Header{headerUserAgent: {r.c.userAgent}})
	cancelDial()
	if err != nil {
		return err
	}

	// The reader's context is NOT derived from ctx: on shutdown the connection is closed cleanly (1000) first, and only
	// then is the reader stopped.
	connCtx, cancel := context.WithCancel(context.WithoutCancel(ctx))
	s := &rtSession{conn: conn, ids: &r.ids, frames: make(chan []byte, realtimeInboundQueueSize), readErr: make(chan error, 1),
		denied: map[string]bool{}, revocations: map[string]int{}, resubscribeAt: map[string]time.Time{}, awaitingRegrant: map[string]bool{}}
	readerDone := make(chan struct{})
	go func() {
		defer close(readerDone)
		defer close(s.frames)
		for {
			b, err := conn.ReadFrame(connCtx)
			if err != nil {
				s.readErr <- err
				return
			}
			select {
			case s.frames <- b:
			case <-connCtx.Done():
				s.readErr <- connCtx.Err()
				return
			}
		}
	}()
	defer func() {
		_ = conn.Close()
		cancel()
		<-readerDone
	}()

	if err := r.handshake(ctx, s, tok.AccessToken); err != nil {
		return err
	}
	r.setState(RealtimeConnected, nil)
	return r.loop(ctx, s)
}

// handshake: hello (with resume) → welcome → subscribe → subscribed.
func (r *RealtimeClient) handshake(ctx context.Context, s *rtSession, credential string) error {
	resume := r.resumeRequest()
	helloID, err := s.send(ctx, frameHello, nil, nil, helloPayload{
		Credential: credential,
		Principal:  helloPrincipalApplication,
		Resume:     resume,
	})
	if err != nil {
		return err
	}
	f, err := s.await(ctx, helloID, r.cfg.HandshakeTimeout)
	if err != nil {
		return err
	}
	if f.Type == frameError {
		var p errorPayload
		_ = json.Unmarshal(f.Payload, &p)
		rerr := &RealtimeError{Code: p.Code, Detail: p.Detail}
		if p.Code == RealtimeErrSubscriptionLimitExceeded && p.RetryAfterSeconds > 0 {
			// The server closes 1001 (retryable) after this frame; the hint is a floor for the reconnect.
			rerr.RetryAfter = time.Duration(p.RetryAfterSeconds * float64(time.Second))
		}
		switch p.Code {
		case RealtimeErrUnauthenticated, RealtimeErrSessionRevoked:
			return &authRejected{rerr}
		case RealtimeErrUnsupportedProtocolVersion:
			return &terminalError{rerr}
		}
		return rerr
	}
	if f.Type != frameWelcome {
		return fmt.Errorf("evvapartner: expected welcome, got %q", f.Type)
	}
	var welcome welcomePayload
	if err := json.Unmarshal(f.Payload, &welcome); err != nil {
		return fmt.Errorf("evvapartner: malformed welcome: %w", err)
	}

	// This connection's ref is the next connection's resume token.
	//
	// Item 21: a channel resumed WITH its feed cursor (the application channel) is the source's to continue — the server
	// replays from the journal after the cursor and numbers on from seq+1 "whatever the resume token's fate", and never
	// vouches for it in welcome.resume.channels. Its mark is kept and no gap is reported here; a cursor the server cannot
	// serve answers RESUME_REJECTED for the channel (GapResumeRejected → the feed). Only the channels resumed without a
	// cursor follow the token's fate.
	var gaps []Gap
	if resume != nil {
		bySource := map[string]bool{}
		for _, c := range resume.Cursors {
			if c.Cursor != "" {
				bySource[c.Channel] = true
			}
		}
		switch {
		case welcome.Resume == nil || !welcome.Resume.OK:
			reason := "not_accepted"
			if welcome.Resume != nil && welcome.Resume.Reason != "" {
				reason = welcome.Resume.Reason
			}
			if reason == resumeMalformed {
				// The server could not parse the resume at all, so it stashed no feed cursor either: every channel —
				// cursor-resumed ones included — starts from now (parity with the TypeScript reference).
				bySource = map[string]bool{}
			}
			// A refused resume replays nothing and seeds no cursor: every channel starts from now, and a mark kept
			// from the old stream would drop the new stream's frames as duplicates.
			refused := false
			for ch := range r.lastSeq {
				if bySource[ch] {
					continue
				}
				r.lastSeq[ch] = realtimeSeqNone
				refused = true
			}
			if refused || len(bySource) == 0 {
				gaps = append(gaps, Gap{Reason: GapResumeRefused, Detail: reason})
			}
		case welcome.Resume.Channels != nil:
			vouched := map[string]bool{}
			for _, ch := range *welcome.Resume.Channels {
				vouched[ch] = true
			}
			for _, c := range resume.Cursors {
				if !vouched[c.Channel] && !bySource[c.Channel] {
					gaps = append(gaps, Gap{Reason: GapResumeUnvouched, Channel: c.Channel})
				}
			}
		}
	}
	r.resumeToken = welcome.ConnectionRef

	for start := 0; start < len(r.channels); start += realtimeMaxChannelsPerFrame {
		end := min(start+realtimeMaxChannelsPerFrame, len(r.channels))
		batch := r.channels[start:end]
		subID, err := s.send(ctx, frameSubscribe, nil, nil, channelsPayload{Channels: batch})
		if err != nil {
			return err
		}
		f, err := s.await(ctx, subID, r.cfg.HandshakeTimeout)
		if err != nil {
			return err
		}
		if f.Type == frameError {
			var p errorPayload
			_ = json.Unmarshal(f.Payload, &p)
			return &terminalError{&RealtimeError{Code: p.Code, Detail: p.Detail}}
		}
		if f.Type != frameSubscribed {
			return fmt.Errorf("evvapartner: expected subscribed, got %q", f.Type)
		}
		var sp subscriptionPayload
		if err := json.Unmarshal(f.Payload, &sp); err != nil {
			return fmt.Errorf("evvapartner: malformed subscribed: %w", err)
		}
		for _, ch := range sp.Granted {
			if _, ok := r.lastSeq[ch]; !ok && r.wanted[ch] {
				r.lastSeq[ch] = realtimeSeqNone
			}
		}
		// (Any denial used to stop it.) Denial is uniform for "not allowed" and "no such channel" (server design).
		for _, ch := range sp.Denied {
			if r.wanted[ch] {
				s.denied[ch] = true
				delete(r.lastSeq, ch)
				gaps = append(gaps, Gap{Reason: GapSubscriptionDenied, Channel: ch})
			}
		}
	}
	// Reported once the channels are held again, so a catch-up triggered by the gap cannot miss what arrives live.
	for _, g := range gaps {
		r.gap(ctx, g)
	}
	if r.everyChannelDenied(s) {
		return &terminalError{&SubscriptionDeniedError{Channels: r.deniedChannels(s)}}
	}
	return nil
}

func (r *RealtimeClient) everyChannelDenied(s *rtSession) bool {
	if len(r.wanted) == 0 {
		return false
	}
	for ch := range r.wanted {
		if !s.denied[ch] {
			return false
		}
	}
	return true
}

func (r *RealtimeClient) deniedChannels(s *rtSession) []string {
	out := make([]string, 0, len(s.denied))
	for _, ch := range r.channels {
		if s.denied[ch] {
			out = append(out, ch)
		}
	}
	return out
}

// dueResubscribes sends the one paced re-subscribe of every revoked channel whose time has come; it reports whether
// any was due. The answer arrives as a `subscribed` frame in loop.
func (r *RealtimeClient) dueResubscribes(ctx context.Context, s *rtSession) (bool, error) {
	now := time.Now()
	var due []string
	for _, ch := range r.channels {
		if at, ok := s.resubscribeAt[ch]; ok && !at.After(now) {
			delete(s.resubscribeAt, ch)
			if !s.denied[ch] {
				due = append(due, ch)
			}
		}
	}
	if len(due) == 0 {
		return false, nil
	}
	_, err := s.send(ctx, frameSubscribe, nil, nil, channelsPayload{Channels: due})
	return true, err
}

func (s *rtSession) nextResubscribe() (time.Time, bool) {
	var next time.Time
	for _, at := range s.resubscribeAt {
		if next.IsZero() || at.Before(next) {
			next = at
		}
	}
	return next, !next.IsZero()
}

// onSubscribed handles the answer to a re-subscribe after SUBSCRIPTION_REVOKED: granted → held again and
// GapSubscriptionRestored; denied → GapSubscriptionDenied, and Run stops when every channel is denied.
func (r *RealtimeClient) onSubscribed(ctx context.Context, s *rtSession, f *frame) error {
	var sp subscriptionPayload
	if err := json.Unmarshal(f.Payload, &sp); err != nil {
		return nil
	}
	for _, ch := range sp.Granted {
		if !r.wanted[ch] || !s.awaitingRegrant[ch] {
			continue
		}
		delete(s.awaitingRegrant, ch)
		r.lastSeq[ch] = realtimeSeqNone
		r.gap(ctx, Gap{Reason: GapSubscriptionRestored, Channel: ch})
	}
	for _, ch := range sp.Denied {
		if !r.wanted[ch] {
			continue
		}
		delete(s.awaitingRegrant, ch)
		s.denied[ch] = true
		delete(r.lastSeq, ch)
		r.gap(ctx, Gap{Reason: GapSubscriptionDenied, Channel: ch})
	}
	if len(sp.Denied) > 0 && r.everyChannelDenied(s) {
		return &terminalError{&SubscriptionDeniedError{Channels: r.deniedChannels(s)}}
	}
	return nil
}

func (r *RealtimeClient) onSubscriptionRevoked(ctx context.Context, s *rtSession, ch, detail string) {
	if !r.wanted[ch] || s.denied[ch] {
		return // not ours to act on
	}
	delete(r.lastSeq, ch)
	s.revocations[ch]++
	s.awaitingRegrant[ch] = true
	shift := min(s.revocations[ch]-1, 5)
	delay := min(30*time.Second, time.Second<<shift)
	s.resubscribeAt[ch] = time.Now().Add(delay)
	r.gap(ctx, Gap{Reason: GapSubscriptionRevoked, Channel: ch, Detail: detail})
}

// resumeCursorPattern is asyncapi ResumeRequest.cursors[].cursor: a cursor outside it is not sent (the seq alone then
// asks for a token resume).
var resumeCursorPattern = regexp.MustCompile(`^[A-Za-z0-9._~-]{1,512}$`)

// The server keeps resume state for about 60 s, per process, so persisting them across a restart would rarely help;
// after a restart the durable feed (EventStream) restores completeness from the checkpoint instead.
func (r *RealtimeClient) resumeRequest() *resumeRequest {
	if r.resumeToken == "" {
		return nil
	}
	cursors := make([]channelCursor, 0, len(r.channels))
	for _, ch := range r.channels {
		seq, ok := r.lastSeq[ch]
		if !ok {
			continue
		}
		if len(cursors) == realtimeMaxResumeCursors {
			break
		}
		cc := channelCursor{Channel: ch, Seq: seq}
		if cur := r.lastCursor[ch]; cur != "" && seq > realtimeSeqNone && resumeCursorPattern.MatchString(cur) {
			cc.Cursor = cur
		}
		cursors = append(cursors, cc)
	}
	return &resumeRequest{Token: r.resumeToken, Cursors: cursors, Supersede: true}
}

// loop handles frames until the connection ends. Any inbound frame proves liveness; after HeartbeatInterval of
// silence a ping is sent, and HeartbeatTimeout more of silence ends the connection.
func (r *RealtimeClient) loop(ctx context.Context, s *rtSession) error {
	lastRx := time.Now()
	pingSent := time.Time{}
	for {
		var wait time.Duration
		if pingSent.IsZero() {
			wait = r.cfg.HeartbeatInterval - time.Since(lastRx)
		} else {
			wait = r.cfg.HeartbeatTimeout - time.Since(pingSent)
		}
		if next, ok := s.nextResubscribe(); ok && time.Until(next) < wait {
			wait = time.Until(next)
		}
		if wait <= 0 {
			wait = time.Millisecond
		}
		f, err := s.recv(ctx, wait)
		if errors.Is(err, errRecvTimeout) {
			sent, serr := r.dueResubscribes(ctx, s)
			if serr != nil {
				return serr
			}
			if sent {
				continue // a re-subscribe deadline, not the heartbeat
			}
			if !pingSent.IsZero() {
				return errHeartbeatTimeout
			}
			if _, err := s.send(ctx, framePing, nil, nil, nil); err != nil {
				return err
			}
			pingSent = time.Now()
			continue
		}
		if err != nil {
			return err
		}
		lastRx, pingSent = time.Now(), time.Time{}

		switch f.Type {
		case frameEvent:
			if err := r.onEvent(ctx, s, f); err != nil {
				return err
			}
		case frameError:
			if err := r.onError(ctx, s, f); err != nil {
				return err
			}
		case frameSubscribed:
			if err := r.onSubscribed(ctx, s, f); err != nil {
				return err
			}
		}
	}
}

func (r *RealtimeClient) onEvent(ctx context.Context, s *rtSession, f *frame) error {
	if f.Channel == nil || !r.wanted[*f.Channel] {
		return nil // not a channel this client holds
	}
	ch := *f.Channel
	if f.Seq != nil {
		seq, last := *f.Seq, r.lastSeq[ch]
		if seq == realtimeSeqFirst && last != realtimeSeqNone {
			// The channel's stream started over: the old mark describes a stream that no longer exists.
			r.lastSeq[ch], last = realtimeSeqNone, realtimeSeqNone
			r.gap(ctx, Gap{Reason: GapStreamRestart, Channel: ch})
		}
		if seq <= last {
			return nil // a redelivery: handled and acknowledged already
		}
		if last != realtimeSeqNone && seq > last+1 {
			r.gap(ctx, Gap{Reason: GapSequence, Channel: ch, Detail: fmt.Sprintf("expected seq %d, got %d", last+1, seq)})
		}
	}

	var ev Event
	if err := json.Unmarshal(f.Payload, &ev); err != nil || ev.validate() != nil {
		detail := "invalid event envelope"
		if err != nil {
			detail = err.Error()
		}
		r.gap(ctx, Gap{Reason: GapUndecodable, Channel: ch, Detail: detail})
	} else {
		ev.Source = SourceRealtime
		ev.Channel = ch
		if f.Seq != nil {
			ev.Seq = *f.Seq
		}
		if err := r.process(ctx, &ev); err != nil {
			if errors.Is(err, errStopped) {
				return ctx.Err() // shutting down: not acknowledged, so it is replayed or caught up later
			}
			r.gap(ctx, Gap{Reason: GapHandlerFailed, Channel: ch, EventID: ev.EventID, Detail: err.Error()})
		}
	}

	if f.Seq != nil {
		seq := *f.Seq
		r.lastSeq[ch] = seq
		if ev.Cursor != "" {
			r.lastCursor[ch] = ev.Cursor // handled (or reported as a gap the feed owns): resume after it
		}
		// Cumulative acknowledgement, AFTER the handler: "I have everything through seq on this channel".
		if _, err := s.send(ctx, frameAck, &ch, &seq, nil); err != nil {
			return err
		}
	}
	return nil
}

// process delivers one event with bounded retries. It waits while an EventStream catch-up holds the gate.
//
// Completeness is the durable feed's job: EventStream re-delivers the event from there, under FeedConfig's own retry
// and poison policy.
func (r *RealtimeClient) process(ctx context.Context, ev *Event) error {
	for attempt := 1; ; attempt++ {
		if r.cfg.gate != nil {
			if err := r.cfg.gate.wait(ctx); err != nil {
				return errStopped
			}
		}
		hctx, cancel := graceContext(ctx, r.cfg.ShutdownGrace)
		_, err := r.disp.deliver(hctx, ev)
		cancel()
		if err == nil {
			return nil
		}
		r.logger.Warn("evvapartner: event handler failed", slog.String("eventId", ev.EventID), slog.String("type", ev.Type),
			slog.Int("attempt", attempt), slog.String("error", err.Error()))
		if attempt >= r.cfg.MaxHandlerAttempts {
			return err
		}
		if sleepCtx(ctx, fullJitter(attempt, 200*time.Millisecond, 5*time.Second)) != nil {
			return errStopped
		}
	}
}

func (r *RealtimeClient) onError(ctx context.Context, s *rtSession, f *frame) error {
	var p errorPayload
	_ = json.Unmarshal(f.Payload, &p)
	switch p.Code {
	case RealtimeErrResumeRejected:
		ch := channelOfError(f, p)
		if r.wanted[ch] {
			// The server reset its cursor for the channel; ours must follow or the new stream reads as duplicates.
			r.lastSeq[ch] = realtimeSeqNone
			r.gap(ctx, Gap{Reason: GapResumeRejected, Channel: ch, Detail: p.Detail})
		}
	case RealtimeErrSubscriptionRevoked:
		r.onSubscriptionRevoked(ctx, s, channelOfError(f, p), p.Detail)
	case RealtimeErrUnauthenticated, RealtimeErrSessionRevoked:
		return &authRejected{&RealtimeError{Code: p.Code, Detail: p.Detail}}
	default:
		r.logger.Warn("evvapartner: realtime error frame", slog.String("code", p.Code), slog.String("detail", p.Detail))
	}
	return nil
}
