// Package evvawt is the optional WebTransport transport for the EVVA Partner SDK's realtime client.
//
// WebSocket is the default and the right choice for almost every server: it works through every proxy and load
// balancer. WebTransport (HTTP/3 over QUIC, UDP/443) reaches the platform's Go realtime edge directly and avoids TCP
// head-of-line blocking. The frames and their semantics are identical; only the framing differs: one bidirectional
// stream carrying `uint32 big-endian length || JSON` records.
//
//	rt, err := client.NewRealtimeClient(evvapartner.RealtimeConfig{
//		Handler:   handle,
//		Transport: &evvawt.Transport{},
//	})
//
// The module is separate from the core SDK so that applications not using it do not pull QUIC into their build.
package evvawt

import (
	"context"
	"crypto/tls"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"sync"
	"time"

	"github.com/quic-go/quic-go"
	"github.com/quic-go/webtransport-go"
	evvapartner "go.evvahub.com/partner"
)

// Transport dials WebTransport sessions. The zero value is ready to use.
type Transport struct {
	// TLSClientConfig customises TLS (e.g. RootCAs in tests). TLS 1.3 is always required.
	TLSClientConfig *tls.Config
	// QUICConfig customises QUIC. Datagrams and stream-reset partial delivery are always enabled: WebTransport
	// requires both.
	QUICConfig *quic.Config
	// MaxFrameBytes bounds one inbound frame, checked on the declared length before any body byte is buffered.
	// Default 1 MiB.
	MaxFrameBytes int
	// ApplicationProtocols offered to the edge. Default: evvapartner.RealtimeWebTransportProtocol.
	ApplicationProtocols []string
}

var _ evvapartner.RealtimeTransport = (*Transport)(nil)

const (
	headerBytes          = 4
	defaultMaxFrameBytes = 1 << 20
	clientClosedCode     = webtransport.SessionErrorCode(1) // WTRP CloseClientClosed
	closeWait            = 2 * time.Second
)

// Name implements evvapartner.RealtimeTransport.
func (t *Transport) Name() string { return "webtransport" }

// Dial implements evvapartner.RealtimeTransport. A wss:// endpoint is dialled as https:// — the same host and path
// (/realtime), over HTTP/3. No Origin and no cookie are sent; the credential travels in the hello frame.
func (t *Transport) Dial(ctx context.Context, endpoint *url.URL, header http.Header) (evvapartner.RealtimeConn, error) {
	if endpoint.RawQuery != "" || endpoint.ForceQuery {
		return nil, errors.New("evvawt: the realtime URL must not carry a query string")
	}
	u := *endpoint
	switch u.Scheme {
	case "wss", "https":
		u.Scheme = "https"
	default:
		return nil, fmt.Errorf("evvawt: WebTransport needs an https/wss endpoint, got %q", endpoint.Scheme)
	}

	tlsConf := &tls.Config{}
	if t.TLSClientConfig != nil {
		tlsConf = t.TLSClientConfig.Clone()
	}
	if tlsConf.MinVersion < tls.VersionTLS13 {
		tlsConf.MinVersion = tls.VersionTLS13
	}
	quicConf := &quic.Config{}
	if t.QUICConfig != nil {
		quicConf = t.QUICConfig.Clone()
	}
	quicConf.EnableDatagrams = true
	quicConf.EnableStreamResetPartialDelivery = true
	protocols := t.ApplicationProtocols
	if len(protocols) == 0 {
		protocols = []string{evvapartner.RealtimeWebTransportProtocol}
	}
	wt := &webtransport.Transport{
		TLSClientConfig:      tlsConf,
		QUICConfig:           quicConf,
		ApplicationProtocols: protocols,
	}

	h := http.Header{}
	for k, v := range header {
		switch http.CanonicalHeaderKey(k) {
		case "Origin", "Cookie", "Authorization":
			continue // never: see the package documentation
		}
		h[k] = v
	}
	resp, session, err := wt.Dial(ctx, u.String(), h)
	if resp != nil && (resp.StatusCode < 200 || resp.StatusCode > 299) {
		// Run backs off by Retry-After.
		_ = wt.Close()
		return nil, evvapartner.NewUpgradeRefusedError("webtransport", resp, err)
	}
	if err != nil {
		_ = wt.Close()
		return nil, fmt.Errorf("evvawt: dial: %w", err)
	}
	stream, err := session.OpenStreamSync(ctx)
	if err != nil {
		_ = session.CloseWithError(0, "")
		_ = wt.Close()
		return nil, fmt.Errorf("evvawt: opening the frame stream: %w", err)
	}
	max := t.MaxFrameBytes
	if max <= 0 {
		max = defaultMaxFrameBytes
	}
	return &conn{transport: wt, session: session, stream: stream, maxFrame: max}, nil
}

type conn struct {
	transport *webtransport.Transport
	session   *webtransport.Session
	stream    *webtransport.Stream
	maxFrame  int
	writeMu   sync.Mutex
	closeOnce sync.Once
}

// ReadFrame reads one length-prefixed frame. A closed session becomes *evvapartner.RealtimeCloseError carrying the
// edge's WTRP close reason.
func (c *conn) ReadFrame(ctx context.Context) ([]byte, error) {
	stop := context.AfterFunc(ctx, func() { _ = c.stream.SetReadDeadline(time.Now()) })
	defer stop()
	var header [headerBytes]byte
	if _, err := io.ReadFull(c.stream, header[:]); err != nil {
		return nil, c.mapErr(ctx, err)
	}
	n := binary.BigEndian.Uint32(header[:])
	if int64(n) > int64(c.maxFrame) {
		return nil, fmt.Errorf("evvawt: frame of %d bytes exceeds %d", n, c.maxFrame)
	}
	body := make([]byte, n)
	if _, err := io.ReadFull(c.stream, body); err != nil {
		return nil, c.mapErr(ctx, err)
	}
	return body, nil
}

// WriteFrame writes one length-prefixed frame in a single write.
func (c *conn) WriteFrame(ctx context.Context, frame []byte) error {
	c.writeMu.Lock()
	defer c.writeMu.Unlock()
	if deadline, ok := ctx.Deadline(); ok {
		_ = c.stream.SetWriteDeadline(deadline)
		defer func() { _ = c.stream.SetWriteDeadline(time.Time{}) }()
	}
	buf := make([]byte, headerBytes+len(frame))
	binary.BigEndian.PutUint32(buf, uint32(len(frame)))
	copy(buf[headerBytes:], frame)
	if _, err := c.stream.Write(buf); err != nil {
		return c.mapErr(ctx, err)
	}
	return nil
}

// Close ends the session as CLIENT_CLOSED and releases the QUIC connection.
func (c *conn) Close() error {
	c.closeOnce.Do(func() {
		done := make(chan struct{})
		go func() {
			// CloseWithError waits for the session to wind down; bounded so a dead peer cannot hold Close.
			_ = c.session.CloseWithError(clientClosedCode, "")
			close(done)
		}()
		select {
		case <-done:
		case <-time.After(closeWait):
		}
		_ = c.transport.Close()
	})
	return nil
}

func (c *conn) mapErr(ctx context.Context, err error) error {
	var se *webtransport.SessionError
	if errors.As(err, &se) {
		code := uint32(se.ErrorCode)
		return &evvapartner.RealtimeCloseError{
			Transport: "webtransport",
			Code:      int(code),
			Reason:    evvapartner.WebTransportCloseReason(code),
			Message:   se.Message,
		}
	}
	if ctx.Err() != nil {
		return ctx.Err()
	}
	return err
}
