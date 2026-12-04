package evvawt

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/big"
	"net"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/quic-go/quic-go"
	"github.com/quic-go/quic-go/http3"
	"github.com/quic-go/webtransport-go"
	evvapartner "go.evvahub.com/partner"
)

const appID = "11111111-2222-4333-8444-555555555555"

var channel = evvapartner.ApplicationChannel(appID)

type wtServer struct {
	t    *testing.T
	addr string
	pool *x509.CertPool
	mu   sync.Mutex
	n    int
	// closing is set (under mu) when the test ends; sessions is every session goroutine, waited for before the test
	// returns, so none reports after it completed.
	closing  bool
	sessions sync.WaitGroup
	script   func(n int, s *wtSession)
}

type wtSession struct {
	t      *testing.T
	srv    *wtServer
	sess   *webtransport.Session
	stream *webtransport.Stream
}

// errorf reports a server-side failure unless the server is shutting down: closing the sessions at the end of a test
// fails their reads, which is not a finding.
func (s *wtServer) errorf(format string, args ...any) {
	s.mu.Lock()
	closing := s.closing
	s.mu.Unlock()
	if !closing {
		s.t.Errorf(format, args...)
	}
}

func (s *wtSession) errorf(format string, args ...any) { s.srv.errorf(format, args...) }

func newWTServer(t *testing.T, script func(n int, s *wtSession)) *wtServer {
	t.Helper()
	cert, pool := selfSigned(t)
	h3 := &http3.Server{
		TLSConfig:  http3.ConfigureTLSConfig(&tls.Config{Certificates: []tls.Certificate{cert}, MinVersion: tls.VersionTLS13}),
		QUICConfig: &quic.Config{EnableDatagrams: true, EnableStreamResetPartialDelivery: true},
	}
	webtransport.ConfigureHTTP3Server(h3)
	srv := &wtServer{t: t, pool: pool, script: script}
	wt := &webtransport.Server{H3: h3, ApplicationProtocols: []string{evvapartner.RealtimeWebTransportProtocol}}
	mux := http.NewServeMux()
	mux.HandleFunc("/realtime", func(w http.ResponseWriter, r *http.Request) {
		if r.URL.RawQuery != "" || r.Header.Get("Origin") != "" || r.Header.Get("Cookie") != "" || r.Header.Get("Authorization") != "" {
			srv.errorf("CONNECT carried query=%q origin=%q cookie=%q auth=%q", r.URL.RawQuery, r.Header.Get("Origin"), r.Header.Get("Cookie"), r.Header.Get("Authorization"))
		}
		if !strings.HasPrefix(r.Header.Get("User-Agent"), "evva-partner-sdk-go/") {
			srv.errorf("User-Agent = %q", r.Header.Get("User-Agent"))
		}
		sess, err := wt.Upgrade(w, r)
		if err != nil {
			srv.errorf("upgrade: %v", err)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		srv.mu.Lock()
		if srv.closing {
			srv.mu.Unlock()
			return
		}
		srv.n++
		n := srv.n
		srv.sessions.Add(1)
		srv.mu.Unlock()
		go func() {
			defer srv.sessions.Done()
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			stream, err := sess.AcceptStream(ctx)
			if err != nil {
				// The client may abandon a session before opening its stream (its context ended while reconnecting);
				// each test asserts what the client did.
				return
			}
			script(n, &wtSession{t: t, srv: srv, sess: sess, stream: stream})
		}()
	})
	h3.Handler = mux
	pc, err := net.ListenPacket("udp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	go func() { _ = wt.Serve(pc) }()
	t.Cleanup(func() {
		srv.mu.Lock()
		srv.closing = true
		srv.mu.Unlock()
		_ = wt.Close()
		_ = pc.Close()
		// Bounded: a script blocked on the test's own channels (a failing test) must not hang the run.
		finished := make(chan struct{})
		go func() { srv.sessions.Wait(); close(finished) }()
		select {
		case <-finished:
		case <-time.After(15 * time.Second):
			t.Error("a server session did not finish within 15s of the end of the test")
		}
	})
	srv.addr = pc.LocalAddr().String()
	return srv
}

func (s *wtSession) read() map[string]any {
	_ = s.stream.SetReadDeadline(time.Now().Add(5 * time.Second))
	var h [4]byte
	if _, err := io.ReadFull(s.stream, h[:]); err != nil {
		s.errorf("server read header: %v", err)
		return nil
	}
	body := make([]byte, binary.BigEndian.Uint32(h[:]))
	if _, err := io.ReadFull(s.stream, body); err != nil {
		s.errorf("server read body: %v", err)
		return nil
	}
	var f map[string]any
	if err := json.Unmarshal(body, &f); err != nil {
		s.errorf("client frame is not JSON: %s", body)
	}
	return f
}

func (s *wtSession) expect(typ string) map[string]any {
	f := s.read()
	if f == nil || f["type"] != typ {
		s.errorf("got %v, want %s", f, typ)
		return nil
	}
	return f
}

var frameN struct {
	sync.Mutex
	n int
}

func (s *wtSession) send(typ, frameID string, ch *string, seq *int64, payload any) {
	if frameID == "" {
		frameN.Lock()
		frameN.n++
		frameID = fmt.Sprintf("s-%d", frameN.n)
		frameN.Unlock()
	}
	b, _ := json.Marshal(map[string]any{
		"protocolVersion": 1, "type": typ, "frameId": frameID, "sentAt": time.Now().UTC().Format("2006-01-02T15:04:05.000Z"),
		"channel": ch, "seq": seq, "correlationId": nil, "payload": payload,
	})
	out := make([]byte, 4+len(b))
	binary.BigEndian.PutUint32(out, uint32(len(b)))
	copy(out[4:], b)
	if _, err := s.stream.Write(out); err != nil {
		s.t.Logf("server write: %v", err)
	}
}

func (s *wtSession) handshake(connRef string, resume any) map[string]any {
	hello := s.expect("hello")
	if hello == nil {
		return nil
	}
	if resume == nil {
		resume = map[string]any{"attempted": false, "ok": false}
	}
	s.send("welcome", hello["frameId"].(string), nil, nil, map[string]any{"connectionRef": connRef, "protocolVersion": 1, "transport": "webtransport", "resume": resume})
	sub := s.expect("subscribe")
	if sub == nil {
		return nil
	}
	s.send("subscribed", sub["frameId"].(string), nil, nil, map[string]any{"granted": []string{channel}, "denied": []string{}})
	return hello["payload"].(map[string]any)
}

func envelope(id string) map[string]any {
	return map[string]any{"eventId": id, "type": evvapartner.EventMessageReceived, "schemaVersion": 1, "cursor": "c-" + id,
		"occurredAt": "2026-12-01T10:00:00.000Z", "publishedAt": "2026-12-01T10:00:00.000Z", "data": map[string]any{"messageId": "m"}}
}

func newRealtime(t *testing.T, srv *wtServer, maxFrame int, h evvapartner.EventHandler) *evvapartner.RealtimeClient {
	t.Helper()
	c, err := evvapartner.NewClient(evvapartner.Config{
		BaseURL: "https://api.example.test", ClientID: "app", TokenSource: evvapartner.StaticTokenSource("evpa_test_static_fake"),
	})
	if err != nil {
		t.Fatal(err)
	}
	rc, err := c.NewRealtimeClient(evvapartner.RealtimeConfig{
		URL: "https://" + srv.addr + "/realtime", ApplicationID: appID, Handler: h,
		Transport:          &Transport{TLSClientConfig: &tls.Config{RootCAs: srv.pool}, MaxFrameBytes: maxFrame},
		ReconnectBaseDelay: 5 * time.Millisecond, ReconnectMaxDelay: 20 * time.Millisecond, MaxHandlerAttempts: 1,
	})
	if err != nil {
		t.Fatal(err)
	}
	return rc
}

func TestWebTransportSpeaksTheFrameProtocolResumesAndMapsCloseCodes(t *testing.T) {
	handlerStarted := make(chan struct{})
	release := make(chan struct{})
	srv := newWTServer(t, func(n int, s *wtSession) {
		switch n {
		case 1:
			hello := s.handshake("aaaaaaaa-0000-4000-8000-000000000001", nil)
			if hello == nil {
				return
			}
			if hello["credential"] != "evpa_test_static_fake" || hello["principal"] != "application" {
				t.Errorf("hello = %v", hello)
			}
			ch, seq := channel, int64(1)
			s.send("event", "", &ch, &seq, envelope("e1"))
			<-handlerStarted
			close(release)
			ack := s.expect("ack")
			if ack == nil || ack["seq"] != float64(1) || ack["channel"] != channel {
				t.Errorf("ack = %v", ack)
			}
			_ = s.sess.CloseWithError(8, "SERVER_SHUTDOWN") // retryable: the client reconnects
		case 2:
			hello := s.handshake("aaaaaaaa-0000-4000-8000-000000000002", map[string]any{"attempted": true, "ok": true, "channels": []string{channel}})
			if hello == nil {
				return
			}
			resume, _ := hello["resume"].(map[string]any)
			if resume["token"] != "aaaaaaaa-0000-4000-8000-000000000001" {
				t.Errorf("resume = %v", resume)
			}
			_ = s.sess.CloseWithError(5, "PROTOCOL_VIOLATION") // not retryable: Run returns
		}
	})
	var once sync.Once
	rc := newRealtime(t, srv, 0, func(ctx context.Context, ev *evvapartner.Event) error {
		once.Do(func() { close(handlerStarted) })
		<-release
		if ev.EventID != "e1" || ev.Source != evvapartner.SourceRealtime {
			t.Errorf("event = %+v", ev)
		}
		return nil
	})
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	err := rc.Run(ctx)
	var ce *evvapartner.RealtimeCloseError
	if !errors.As(err, &ce) || ce.Transport != "webtransport" || ce.Code != 5 || ce.Reason != evvapartner.CloseProtocolViolation || ce.Retryable() {
		t.Fatalf("Run = %T %v, want a non-retryable PROTOCOL_VIOLATION close", err, err)
	}
}

func TestWebTransportRefusesAnOversizedFrameBeforeBufferingIt(t *testing.T) {
	srv := newWTServer(t, func(n int, s *wtSession) {
		hello := s.expect("hello")
		if hello == nil {
			return
		}
		var h [4]byte
		binary.BigEndian.PutUint32(h[:], 64<<10) // declares 64 KiB to a client that accepts 1 KiB
		_, _ = s.stream.Write(h[:])
		time.Sleep(500 * time.Millisecond)
	})
	rc := newRealtime(t, srv, 1024, func(context.Context, *evvapartner.Event) error { return nil })
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	// The oversized frame fails the handshake; the client keeps retrying until the context ends, then Run returns nil.
	if err := rc.Run(ctx); err != nil {
		t.Fatalf("Run = %v", err)
	}
	srv.mu.Lock()
	opened := srv.n
	srv.mu.Unlock()
	if opened < 1 {
		t.Fatal("no session was opened")
	}
}

func TestDialRefusesQueryStringsAndPlainSchemes(t *testing.T) {
	tr := &Transport{}
	for _, raw := range []string{"https://127.0.0.1:1/realtime?token=x", "ws://127.0.0.1:1/realtime"} {
		u, _ := url.Parse(raw)
		if _, err := tr.Dial(context.Background(), u, nil); err == nil {
			t.Errorf("%s accepted", raw)
		}
	}
}

func selfSigned(t *testing.T) (tls.Certificate, *x509.CertPool) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := x509.Certificate{
		SerialNumber: big.NewInt(time.Now().UnixNano()), Subject: pkix.Name{CommonName: "localhost"},
		NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour),
		KeyUsage: x509.KeyUsageDigitalSignature | x509.KeyUsageCertSign, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		BasicConstraintsValid: true, IsCA: true, IPAddresses: []net.IP{net.IPv4(127, 0, 0, 1)}, DNSNames: []string{"localhost"},
	}
	der, err := x509.CreateCertificate(rand.Reader, &tmpl, &tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	parsed, _ := x509.ParseCertificate(der)
	pool := x509.NewCertPool()
	pool.AddCert(parsed)
	return tls.Certificate{Certificate: [][]byte{der}, PrivateKey: key}, pool
}
