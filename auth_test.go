package evvapartner

import (
	"bytes"
	"context"
	"crypto"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"log/slog"
	"math/big"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"
)

func meRoute(m *mockAPI) {
	m.handle("GET", opGetApplicationMe.Path, func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, 200, map[string]any{
			"application": map[string]any{"id": testAppID, "name": "Test app", "clientId": "evc_test", "status": "ACTIVE", "environment": "SANDBOX", "allowedScopes": []string{"read:messages"}},
			"agency":      map[string]any{"id": "ag1"}, "environment": "SANDBOX", "scopes": []string{"read:messages"},
		})
	})
}

func TestClientSecretBasicEncodesCredentialsAndUsesBearer(t *testing.T) {
	m := newMockAPI(t)
	meRoute(m)
	const oddID = "app:with spaces&symbols"
	const oddSecret = "s3cr:et+/="
	m.clientAuth = func(r *http.Request, form url.Values) error {
		if form.Get("client_secret") != "" || form.Get("client_assertion") != "" {
			return fmt.Errorf("credential in body")
		}
		id, secret, ok := r.BasicAuth()
		if !ok {
			return fmt.Errorf("no basic auth")
		}
		id, _ = url.QueryUnescape(id)
		secret, _ = url.QueryUnescape(secret)
		if id != oddID || secret != oddSecret {
			return fmt.Errorf("got %q/%q", id, secret)
		}
		return nil
	}
	c, _ := m.newTestClient(t, func(cfg *Config) {
		cfg.ClientID, cfg.ClientSecret = oddID, Secret(oddSecret)
		cfg.Scopes = []string{"read:messages", "write:messages"}
	})
	app, err := c.App.Me(ctxTimeout(t, 5*time.Second))
	if err != nil {
		t.Fatalf("Me: %v", err)
	}
	if app.ID != testAppID {
		t.Fatalf("app id = %q", app.ID)
	}
	form := m.tokenForms[0]
	if form.Get("grant_type") != "client_credentials" || form.Get("scope") != "read:messages write:messages" {
		t.Fatalf("token form = %v", form)
	}
	req := m.recorded()[0]
	if !strings.HasPrefix(req.Header.Get("Authorization"), "Bearer evpa_test_") {
		t.Fatalf("Authorization = %q", req.Header.Get("Authorization"))
	}
}

func TestClientSecretPostSendsCredentialsInBody(t *testing.T) {
	m := newMockAPI(t)
	meRoute(m)
	m.clientAuth = func(r *http.Request, form url.Values) error {
		if r.Header.Get("Authorization") != "" {
			return fmt.Errorf("unexpected Authorization header")
		}
		if form.Get("client_id") != testClientID || form.Get("client_secret") != testClientSecret {
			return fmt.Errorf("bad body credentials")
		}
		return nil
	}
	c, _ := m.newTestClient(t, func(cfg *Config) { cfg.AuthMethod = AuthClientSecretPost })
	if _, err := c.App.Me(ctxTimeout(t, 5*time.Second)); err != nil {
		t.Fatalf("Me: %v", err)
	}
}

// verifyAssertion checks a private_key_jwt assertion exactly as a server would: structure, header, claims and the
// signature against the PUBLIC key with crypto/rsa or crypto/ecdsa directly (not through the SDK's code).
func verifyAssertion(t *testing.T, assertion string, pub crypto.PublicKey, wantAlg, wantKid, wantAud string, now time.Time) (jti string) {
	t.Helper()
	parts := strings.Split(assertion, ".")
	if len(parts) != 3 {
		t.Fatalf("assertion has %d parts", len(parts))
	}
	dec := base64.RawURLEncoding
	hb, err := dec.DecodeString(parts[0])
	if err != nil {
		t.Fatalf("header b64: %v", err)
	}
	var header map[string]string
	if err := json.Unmarshal(hb, &header); err != nil {
		t.Fatalf("header json: %v", err)
	}
	if header["alg"] != wantAlg || header["kid"] != wantKid || header["typ"] != "JWT" {
		t.Fatalf("header = %v", header)
	}
	cb, err := dec.DecodeString(parts[1])
	if err != nil {
		t.Fatalf("claims b64: %v", err)
	}
	var claims map[string]any
	if err := json.Unmarshal(cb, &claims); err != nil {
		t.Fatalf("claims json: %v", err)
	}
	if claims["iss"] != testClientID || claims["sub"] != testClientID || claims["aud"] != wantAud {
		t.Fatalf("claims = %v", claims)
	}
	iat, exp := int64(claims["iat"].(float64)), int64(claims["exp"].(float64))
	if iat > now.Unix()+5 || iat < now.Unix()-5 {
		t.Fatalf("iat %d not near now %d", iat, now.Unix())
	}
	if exp <= iat || exp-iat > 300 {
		t.Fatalf("exp-iat = %d, want (0, 300]", exp-iat)
	}
	jti, _ = claims["jti"].(string)
	if jti == "" {
		t.Fatal("no jti")
	}
	sig, err := dec.DecodeString(parts[2])
	if err != nil {
		t.Fatalf("sig b64: %v", err)
	}
	digest := sha256.Sum256([]byte(parts[0] + "." + parts[1]))
	switch k := pub.(type) {
	case *rsa.PublicKey:
		if err := rsa.VerifyPKCS1v15(k, crypto.SHA256, digest[:], sig); err != nil {
			t.Fatalf("RS256 signature does not verify: %v", err)
		}
	case *ecdsa.PublicKey:
		if len(sig) != 64 {
			t.Fatalf("ES256 signature is %d bytes, want 64 (JOSE r||s)", len(sig))
		}
		r, s := new(big.Int).SetBytes(sig[:32]), new(big.Int).SetBytes(sig[32:])
		if !ecdsa.Verify(k, digest[:], r, s) {
			t.Fatal("ES256 signature does not verify")
		}
	default:
		t.Fatalf("unexpected key %T", pub)
	}
	return jti
}

func TestPrivateKeyJWTSignaturesVerifyWithThePublicKey(t *testing.T) {
	rsaKey, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	ecKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name string
		key  crypto.Signer
		alg  string
	}{{"RS256", rsaKey, "RS256"}, {"ES256", ecKey, "ES256"}} {
		t.Run(tc.name, func(t *testing.T) {
			m := newMockAPI(t)
			meRoute(m)
			var jtis []string
			var mu sync.Mutex
			m.clientAuth = func(r *http.Request, form url.Values) error {
				if r.Header.Get("Authorization") != "" || form.Get("client_secret") != "" {
					return fmt.Errorf("secret material sent with private_key_jwt")
				}
				if form.Get("client_id") != testClientID ||
					form.Get("client_assertion_type") != "urn:ietf:params:oauth:client-assertion-type:jwt-bearer" {
					return fmt.Errorf("bad form %v", form)
				}
				jti := verifyAssertion(t, form.Get("client_assertion"), tc.key.Public(), tc.alg, "kid-1", m.srv.URL+opIssueToken.Path, time.Now())
				mu.Lock()
				jtis = append(jtis, jti)
				mu.Unlock()
				return nil
			}
			c, _ := m.newTestClient(t, func(cfg *Config) {
				cfg.ClientSecret = ""
				cfg.PrivateKey = tc.key
				cfg.KeyID = "kid-1"
				cfg.AssertionTTL = time.Hour // must be capped at 5 minutes
			})
			ctx := ctxTimeout(t, 10*time.Second)
			if _, err := c.App.Me(ctx); err != nil {
				t.Fatalf("Me: %v", err)
			}
			// A second token (after the first is refused) must use a NEW assertion: jti is single-use.
			m.revokeAll()
			if _, err := c.App.Me(ctx); err != nil {
				t.Fatalf("Me after revoke: %v", err)
			}
			if len(jtis) != 2 || jtis[0] == jtis[1] {
				t.Fatalf("jtis = %v, want two distinct", jtis)
			}
		})
	}
}

func TestParsePrivateKeyPEMAcceptsPKCS8PKCS1SEC1AndRefusesWeakKeys(t *testing.T) {
	rsaKey, _ := rsa.GenerateKey(rand.Reader, 2048)
	ecKey, _ := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	pkcs8, _ := x509.MarshalPKCS8PrivateKey(ecKey)
	sec1, _ := x509.MarshalECPrivateKey(ecKey)
	for name, block := range map[string]*pem.Block{
		"pkcs8": {Type: "PRIVATE KEY", Bytes: pkcs8},
		"pkcs1": {Type: "RSA PRIVATE KEY", Bytes: x509.MarshalPKCS1PrivateKey(rsaKey)},
		"sec1":  {Type: "EC PRIVATE KEY", Bytes: sec1},
	} {
		if _, err := ParsePrivateKeyPEM(pem.EncodeToMemory(block)); err != nil {
			t.Errorf("%s: %v", name, err)
		}
	}
	weak, _ := rsa.GenerateKey(rand.Reader, 1024)
	if _, err := ParsePrivateKeyPEM(pem.EncodeToMemory(&pem.Block{Type: "RSA PRIVATE KEY", Bytes: x509.MarshalPKCS1PrivateKey(weak)})); err == nil {
		t.Error("a 1024-bit RSA key was accepted")
	}
	p384, _ := ecdsa.GenerateKey(elliptic.P384(), rand.Reader)
	p384der, _ := x509.MarshalECPrivateKey(p384)
	if _, err := ParsePrivateKeyPEM(pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: p384der})); err == nil {
		t.Error("a P-384 key was accepted for ES256")
	}
	if _, err := ParsePrivateKeyPEM(pem.EncodeToMemory(&pem.Block{Type: "ENCRYPTED PRIVATE KEY", Bytes: []byte{1}})); err == nil {
		t.Error("encrypted PEM was accepted")
	}
}

func TestTokenIsCachedAndRenewedBeforeExpiry(t *testing.T) {
	m := newMockAPI(t)
	meRoute(m)
	clock := newFakeClock()
	c, _ := m.newTestClient(t, func(cfg *Config) { cfg.now = clock.now })
	ctx := ctxTimeout(t, 10*time.Second)
	for i := 0; i < 5; i++ {
		if _, err := c.App.Me(ctx); err != nil {
			t.Fatal(err)
		}
	}
	if got := m.calls(); got != 1 {
		t.Fatalf("token requests = %d, want 1 (cached)", got)
	}
	clock.advance(830 * time.Second) // TTL 900, renewal 60 s before expiry: still fresh
	if _, err := c.App.Me(ctx); err != nil {
		t.Fatal(err)
	}
	if got := m.calls(); got != 1 {
		t.Fatalf("token requests = %d, want 1 before the renewal window", got)
	}
	clock.advance(15 * time.Second) // 845 s: inside the window, still valid — renewed proactively
	if _, err := c.App.Me(ctx); err != nil {
		t.Fatal(err)
	}
	if got := m.calls(); got != 2 {
		t.Fatalf("token requests = %d, want 2 after proactive renewal", got)
	}
}

func TestTokenRenewalIsSingleFlight(t *testing.T) {
	m := newMockAPI(t)
	meRoute(m)
	release := make(chan struct{})
	var once sync.Once
	m.tokenHook = func(w http.ResponseWriter, r *http.Request, form url.Values) bool {
		<-release
		return false
	}
	c, _ := m.newTestClient(t, nil)
	ctx := ctxTimeout(t, 10*time.Second)
	var wg sync.WaitGroup
	errs := make(chan error, 25)
	for i := 0; i < 25; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, err := c.App.Me(ctx)
			errs <- err
		}()
	}
	time.Sleep(100 * time.Millisecond)
	once.Do(func() { close(release) })
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatal(err)
		}
	}
	if got := m.calls(); got != 1 {
		t.Fatalf("token requests = %d, want exactly 1 for 25 concurrent callers", got)
	}
}

func TestUnauthorizedReauthenticatesOnceAndOnlyOnce(t *testing.T) {
	m := newMockAPI(t)
	m.madeUpPaths = true
	meRoute(m)
	c, _ := m.newTestClient(t, nil)
	ctx := ctxTimeout(t, 10*time.Second)
	if _, err := c.App.Me(ctx); err != nil {
		t.Fatal(err)
	}
	// The API stops accepting the cached token: one re-authentication, and the call succeeds.
	m.revokeAll()
	if _, err := c.App.Me(ctx); err != nil {
		t.Fatalf("after revoke: %v", err)
	}
	if got := m.calls(); got != 2 {
		t.Fatalf("token requests = %d, want 2", got)
	}

	// Every token is refused: exactly one re-authentication, then an AuthError — no loop. A POST without an
	// idempotency key is re-sent after the 401 too: a 401 means it was not processed.
	m.handle("POST", "/partner/v1/x", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, 401, map[string]any{"code": "UNAUTHENTICATED", "error": "nope", "requestId": "req-401"})
	})
	before := m.calls()
	_, err := c.Do(ctx, "POST", "/partner/v1/x", nil, map[string]any{}, nil, WithoutIdempotencyKey())
	var authErr *AuthError
	if !errors.As(err, &authErr) || authErr.StatusCode != 401 || authErr.RequestID != "req-401" {
		t.Fatalf("err = %v, want *AuthError 401 with requestId", err)
	}
	if got := m.calls() - before; got != 1 {
		t.Fatalf("re-authentications = %d, want 1", got)
	}
	posts := 0
	for _, r := range m.recorded() {
		if r.Method == "POST" {
			posts++
		}
	}
	if posts != 2 {
		t.Fatalf("POST attempts = %d, want 2 (original + one after re-auth)", posts)
	}
}

func TestTokenEndpointRefusalIsAuthErrorAndNotRetried(t *testing.T) {
	m := newMockAPI(t)
	meRoute(m)
	c, _ := m.newTestClient(t, func(cfg *Config) { cfg.ClientSecret = "wrong" })
	_, err := c.App.Me(ctxTimeout(t, 5*time.Second))
	var authErr *AuthError
	if !errors.As(err, &authErr) || authErr.Code != "invalid_client" || authErr.Message == "" {
		t.Fatalf("err = %#v, want AuthError invalid_client", err)
	}
	if got := m.calls(); got != 1 {
		t.Fatalf("token requests = %d, want 1 (no retry on invalid_client)", got)
	}
}

func TestTokenEndpointOutageIsRetriedAndValidTokenKeptDuringRenewalFailure(t *testing.T) {
	m := newMockAPI(t)
	meRoute(m)
	clock := newFakeClock()
	var failing bool
	var mu sync.Mutex
	m.tokenHook = func(w http.ResponseWriter, r *http.Request, form url.Values) bool {
		mu.Lock()
		defer mu.Unlock()
		if failing {
			w.Header().Set("Retry-After", "1")
			writeJSON(w, 503, map[string]any{"code": "UNAVAILABLE", "error": "down"})
			return true
		}
		return false
	}
	c, rec := m.newTestClient(t, func(cfg *Config) { cfg.now = clock.now })
	ctx := ctxTimeout(t, 10*time.Second)
	if _, err := c.App.Me(ctx); err != nil {
		t.Fatal(err)
	}
	mu.Lock()
	failing = true
	mu.Unlock()
	clock.advance(850 * time.Second) // renewal due, token still valid for 50 s
	if _, err := c.App.Me(ctx); err != nil {
		t.Fatalf("a failed renewal must keep serving the still-valid token: %v", err)
	}
	if got := m.calls(); got != 1+4 {
		t.Fatalf("token requests = %d, want 1 + 4 attempts of the failed renewal", got)
	}
	for _, d := range rec.all() {
		if d < time.Second {
			t.Fatalf("renewal retry waited %v, less than Retry-After", d)
		}
	}
	clock.advance(60 * time.Second) // now expired: the failure surfaces
	if _, err := c.App.Me(ctx); err == nil {
		t.Fatal("expected an error once the token expired and renewal keeps failing")
	}
}

func TestSecretsAndTokensAreNeverPrintedOrLogged(t *testing.T) {
	m := newMockAPI(t)
	meRoute(m)
	var logs bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug}))
	ecKey, _ := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	c, _ := m.newTestClient(t, func(cfg *Config) { cfg.Logger = logger })
	ctx := ctxTimeout(t, 5*time.Second)
	if _, err := c.App.Me(ctx); err != nil {
		t.Fatal(err)
	}
	m.revokeAll()
	if _, err := c.App.Me(ctx); err != nil { // exercises the re-auth log line
		t.Fatal(err)
	}
	tok, err := c.TokenSource().Token(ctx)
	if err != nil {
		t.Fatal(err)
	}
	cfg := Config{BaseURL: "https://api.example.test", ClientID: testClientID, ClientSecret: Secret(testClientSecret), PrivateKey: ecKey}
	logger.Info("config", slog.Any("cfg", cfg), slog.Any("token", tok), slog.Any("secret", cfg.ClientSecret))
	printed := fmt.Sprintf("%v %+v %#v %s %v %+v %#v %s", cfg, cfg, cfg, cfg.ClientSecret, tok, tok, tok, tok.String())
	jsonCfg, _ := json.Marshal(struct{ S Secret }{cfg.ClientSecret})
	for name, out := range map[string]string{"printed": printed, "logs": logs.String(), "json": string(jsonCfg)} {
		if strings.Contains(out, testClientSecret) {
			t.Errorf("%s output contains the client secret", name)
		}
		if strings.Contains(out, tok.AccessToken) {
			t.Errorf("%s output contains the access token", name)
		}
		if strings.Contains(out, ecKey.D.String()) {
			t.Errorf("%s output contains the private key", name)
		}
	}
	if !strings.Contains(printed, "evpa_test_"+redacted) {
		t.Errorf("redacted token should keep its environment prefix: %s", printed)
	}
	if got := RedactHeaders(http.Header{"Authorization": {"Bearer x"}, "X-Request-Id": {"r"}}); got.Get("Authorization") != redacted || got.Get("X-Request-Id") != "r" {
		t.Errorf("RedactHeaders = %v", got)
	}
}

func TestConfigValidation(t *testing.T) {
	cases := map[string]Config{
		"no base url":         {ClientID: "a", ClientSecret: "b"},
		"plain http non-loop": {BaseURL: "http://api.example.test", ClientID: "a", ClientSecret: "b"},
		"query in base url":   {BaseURL: "https://api.example.test/?x=1", ClientID: "a", ClientSecret: "b"},
		"no credential":       {BaseURL: "https://api.example.test", ClientID: "a"},
		"jwt without key":     {BaseURL: "https://api.example.test", ClientID: "a", ClientSecret: "b", AuthMethod: AuthPrivateKeyJWT},
		"unknown method":      {BaseURL: "https://api.example.test", ClientID: "a", ClientSecret: "b", AuthMethod: "magic"},
	}
	for name, cfg := range cases {
		if _, err := NewClient(cfg); err == nil {
			t.Errorf("%s: NewClient accepted an invalid config", name)
		}
	}
	if _, err := NewClient(Config{BaseURL: "https://api.example.test", ClientID: "a", ClientSecret: "b"}); err != nil {
		t.Errorf("valid config refused: %v", err)
	}
}

func TestConfigFromEnv(t *testing.T) {
	ecKey, _ := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	der, _ := x509.MarshalPKCS8PrivateKey(ecKey)
	t.Setenv(EnvBaseURL, "https://api.example.test")
	t.Setenv(EnvClientID, "app_1")
	t.Setenv(EnvClientSecret, "")
	t.Setenv(EnvPrivateKey, string(pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: der})))
	t.Setenv(EnvKeyID, "k1")
	t.Setenv(EnvScopes, "read:messages  write:messages")
	cfg, err := ConfigFromEnv()
	if err != nil {
		t.Fatal(err)
	}
	if m, err := cfg.resolvedAuthMethod(); err != nil || m != AuthPrivateKeyJWT {
		t.Fatalf("method = %v, %v", m, err)
	}
	if len(cfg.Scopes) != 2 || cfg.KeyID != "k1" {
		t.Fatalf("cfg = %v", cfg)
	}
	_ = context.Background()
}
