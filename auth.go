package evvapartner

import (
	"bytes"
	"context"
	"crypto"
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

// Token is an access token. Its value is opaque (`evpa_live_…` / `evpa_test_…`); the SDK never parses it. String,
// GoString and LogValue redact it.
type Token struct {
	AccessToken string
	TokenType   string
	ExpiresAt   time.Time
	Scope       string

	renewAt time.Time
}

// String redacts the token value.
func (t *Token) String() string {
	if t == nil {
		return "<nil>"
	}
	return fmt.Sprintf("Token{%s expires=%s scope=%q}", RedactToken(t.AccessToken), t.ExpiresAt.UTC().Format(time.RFC3339), t.Scope)
}

// GoString redacts the token value for %#v.
func (t *Token) GoString() string { return t.String() }

// LogValue redacts the token value for log/slog.
func (t *Token) LogValue() slog.Value {
	if t == nil {
		return slog.StringValue("<nil>")
	}
	return slog.GroupValue(slog.String("token", RedactToken(t.AccessToken)), slog.Time("expiresAt", t.ExpiresAt), slog.String("scope", t.Scope))
}

// TokenSource supplies access tokens. Implementations must be safe for concurrent use.
type TokenSource interface {
	// Token returns a token that is valid now.
	Token(ctx context.Context) (*Token, error)
	// Invalidate discards accessToken after the API refused it (401). Only that token is discarded: if a concurrent
	// renewal already replaced it, the replacement is kept.
	Invalidate(accessToken string)
}

// StaticTokenSource always returns the same token. For tests and for tokens obtained outside the SDK.
func StaticTokenSource(accessToken string) TokenSource { return staticTokenSource{accessToken} }

type staticTokenSource struct{ token string }

func (s staticTokenSource) Token(context.Context) (*Token, error) {
	return &Token{AccessToken: s.token, TokenType: "Bearer", ExpiresAt: time.Now().Add(time.Hour)}, nil
}
func (staticTokenSource) Invalidate(string) {}

// ClientCredentialsTokenSource obtains tokens with the OAuth 2.0 client_credentials grant.
//
//   - One token is cached and shared by every goroutine.
//   - It is renewed PROACTIVELY, TokenRefreshBefore before it expires, so a request never starts with a token about to
//     lapse — the API's token TTL is 900 s and there is no refresh token.
//   - Renewal is single-flight: however many goroutines need a token at once, one request is made and all of them
//     wait for it. The request runs detached from any one caller's context, so a caller giving up does not fail the
//     others.
//   - If a renewal fails while the current token is still valid, the current token keeps being used and renewal is
//     retried a few seconds later.
//   - Neither the secret, the assertion nor the token is ever logged.
type ClientCredentialsTokenSource struct {
	clientID      string
	secret        Secret
	privateKey    crypto.Signer
	keyID         string
	method        AuthMethod
	scopes        []string
	tokenURL      string
	revokeURL     string
	assertionTTL  time.Duration
	refreshBefore time.Duration

	httpc     *http.Client
	userAgent string
	timeout   time.Duration
	retry     RetryPolicy
	logger    *slog.Logger
	now       func() time.Time
	sleep     func(context.Context, time.Duration) error

	mu          sync.Mutex
	tok         *Token
	inflight    *tokenCall
	nextAttempt time.Time // after a failed renewal, while the current token is still valid
}

type tokenCall struct {
	done chan struct{}
	tok  *Token
	err  error
}

// expirySafety treats a token as expired slightly before its nominal expiry, for clock skew and request latency.
const expirySafety = 5 * time.Second

// renewalRetryAfterFailure spaces renewal attempts while a still-valid token is being served.
const renewalRetryAfterFailure = 5 * time.Second

// tokenFetchBudget bounds one renewal including its retries.
const tokenFetchBudget = 2 * time.Minute

// NewClientCredentialsTokenSource builds the token source NewClient uses by default.
func NewClientCredentialsTokenSource(cfg Config) (*ClientCredentialsTokenSource, error) {
	cfg, err := cfg.withDefaults()
	if err != nil {
		return nil, err
	}
	method, err := cfg.resolvedAuthMethod()
	if err != nil {
		return nil, err
	}
	if cfg.ClientID == "" {
		return nil, errors.New("evvapartner: ClientID is required")
	}
	base, err := parseBaseURL(cfg.BaseURL)
	if err != nil && cfg.TokenURL == "" {
		return nil, err
	}
	tokenURL := cfg.TokenURL
	if tokenURL == "" {
		tokenURL = base.String() + opIssueToken.Path
	} else if _, err := parseBaseURL(tokenURL); err != nil {
		return nil, fmt.Errorf("evvapartner: invalid TokenURL: %w", err)
	}
	revokeURL := strings.TrimSuffix(tokenURL, opIssueToken.Path)
	if revokeURL != tokenURL {
		revokeURL += opRevokeToken.Path
	} else {
		revokeURL = ""
	}
	return &ClientCredentialsTokenSource{
		clientID:      cfg.ClientID,
		secret:        cfg.ClientSecret,
		privateKey:    cfg.PrivateKey,
		keyID:         cfg.KeyID,
		method:        method,
		scopes:        append([]string(nil), cfg.Scopes...),
		tokenURL:      tokenURL,
		revokeURL:     revokeURL,
		assertionTTL:  cfg.AssertionTTL,
		refreshBefore: cfg.TokenRefreshBefore,
		httpc:         cfg.HTTPClient,
		userAgent:     cfg.userAgent(),
		timeout:       cfg.Timeout,
		retry:         cfg.Retry,
		logger:        cfg.Logger,
		now:           cfg.now,
		sleep:         cfg.sleep,
	}, nil
}

// Token returns the cached token, renewing it first when it is within TokenRefreshBefore of expiring.
func (s *ClientCredentialsTokenSource) Token(ctx context.Context) (*Token, error) {
	s.mu.Lock()
	now := s.now()
	cur := s.tok
	if cur != nil && now.Before(cur.renewAt) {
		s.mu.Unlock()
		return cur, nil
	}
	if cur != nil && now.Before(s.nextAttempt) && now.Before(cur.ExpiresAt.Add(-expirySafety)) {
		s.mu.Unlock()
		return cur, nil
	}
	call := s.inflight
	if call == nil {
		call = &tokenCall{done: make(chan struct{})}
		s.inflight = call
		go s.renew(call)
	}
	s.mu.Unlock()

	select {
	case <-call.done:
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	if call.err != nil {
		s.mu.Lock()
		cur = s.tok
		s.mu.Unlock()
		if cur != nil && s.now().Before(cur.ExpiresAt.Add(-expirySafety)) {
			return cur, nil
		}
		return nil, call.err
	}
	return call.tok, nil
}

// Invalidate drops accessToken if it is the cached one.
func (s *ClientCredentialsTokenSource) Invalidate(accessToken string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.tok != nil && s.tok.AccessToken == accessToken {
		s.tok = nil
		s.nextAttempt = time.Time{}
	}
}

// Revoke revokes the cached token at the API and forgets it. Call it at shutdown when a token should not outlive the
// process. A token that was never fetched is a no-op. The client authenticates exactly as on the token endpoint (the
// assertion's aud is the TOKEN endpoint URL), and the request is retried like a token request — revocation is
// idempotent. Parity: the TypeScript and Python SDKs retry it the same way; this one used to send it once.
func (s *ClientCredentialsTokenSource) Revoke(ctx context.Context) error {
	s.mu.Lock()
	cur := s.tok
	s.tok = nil
	s.mu.Unlock()
	if cur == nil || s.revokeURL == "" {
		return nil
	}
	requestID := newUUIDv4()
	var lastErr error
	for attempt := 1; attempt <= s.retry.MaxAttempts; attempt++ {
		if attempt > 1 {
			if err := s.sleep(ctx, s.retry.retryDelay(attempt-1, retryAfterOf(lastErr))); err != nil {
				return errors.Join(lastErr, err)
			}
		}
		form := url.Values{"token": {cur.AccessToken}, "token_type_hint": {"access_token"}}
		_, err := s.post(ctx, s.revokeURL, opRevokeToken.Path, form, requestID)
		if err == nil {
			return nil
		}
		lastErr = err
		if !Retryable(err) || retryAfterOf(err) > s.retry.MaxRetryAfter {
			break
		}
	}
	return lastErr
}

func (s *ClientCredentialsTokenSource) renew(call *tokenCall) {
	tok, err := s.fetch()
	s.mu.Lock()
	if err == nil {
		s.tok = tok
		s.nextAttempt = time.Time{}
	} else {
		s.nextAttempt = s.now().Add(renewalRetryAfterFailure)
	}
	s.inflight = nil
	s.mu.Unlock()
	call.tok, call.err = tok, err
	close(call.done)
}

// fetch requests a token, retrying network errors, 429 and 5xx within the RetryPolicy. Every attempt carries a fresh
// client assertion (an assertion's jti is single-use).
func (s *ClientCredentialsTokenSource) fetch() (*Token, error) {
	ctx, cancel := context.WithTimeout(context.Background(), tokenFetchBudget)
	defer cancel()
	requestID := newUUIDv4() // one id for the whole renewal, retries included
	var lastErr error
	for attempt := 1; attempt <= s.retry.MaxAttempts; attempt++ {
		if attempt > 1 {
			if err := s.sleep(ctx, s.retry.retryDelay(attempt-1, retryAfterOf(lastErr))); err != nil {
				return nil, errors.Join(lastErr, err)
			}
		}
		tok, err := s.fetchOnce(ctx, requestID)
		if err == nil {
			s.logger.Debug("evvapartner: token obtained", slog.Any("token", tok))
			return tok, nil
		}
		lastErr = err
		if !Retryable(err) || retryAfterOf(err) > s.retry.MaxRetryAfter {
			break
		}
	}
	s.logger.Warn("evvapartner: token request failed", slog.String("error", lastErr.Error()))
	return nil, lastErr
}

func (s *ClientCredentialsTokenSource) fetchOnce(ctx context.Context, requestID string) (*Token, error) {
	form := url.Values{"grant_type": {grantTypeClientCredentials}}
	if len(s.scopes) > 0 {
		form.Set("scope", strings.Join(s.scopes, " "))
	}
	started := s.now()
	body, err := s.post(ctx, s.tokenURL, opIssueToken.Path, form, requestID)
	if err != nil {
		return nil, err
	}
	var resp struct {
		AccessToken string `json:"access_token"`
		TokenType   string `json:"token_type"`
		ExpiresIn   int64  `json:"expires_in"`
		Scope       string `json:"scope"`
	}
	if err := json.Unmarshal(body, &resp); err != nil {
		return nil, &NetworkError{Method: opIssueToken.Method, Path: opIssueToken.Path, RequestID: requestID, Err: fmt.Errorf("decoding token response: %w", err)}
	}
	if resp.AccessToken == "" || !strings.EqualFold(resp.TokenType, "Bearer") {
		return nil, &AuthError{&APIError{StatusCode: http.StatusOK, Code: "invalid_token_response", Message: "token endpoint returned no bearer token", Method: opIssueToken.Method, Path: opIssueToken.Path, RequestID: requestID}}
	}
	lifetime := time.Duration(resp.ExpiresIn) * time.Second
	if lifetime <= 0 {
		lifetime = 900 * time.Second
	}
	refresh := s.refreshBefore
	if refresh > lifetime/2 {
		refresh = lifetime / 2
	}
	// Measured from when the request was SENT, so latency shortens the token's life rather than extending it.
	expiresAt := started.Add(lifetime)
	return &Token{
		AccessToken: resp.AccessToken,
		TokenType:   "Bearer",
		ExpiresAt:   expiresAt,
		Scope:       resp.Scope,
		renewAt:     expiresAt.Add(-refresh),
	}, nil
}

// post sends a client-authenticated form to the token or revocation endpoint and returns the 2xx body.
func (s *ClientCredentialsTokenSource) post(ctx context.Context, endpoint, path string, form url.Values, requestID string) ([]byte, error) {
	req, err := http.NewRequest(http.MethodPost, endpoint, nil)
	if err != nil {
		return nil, err
	}
	switch s.method {
	case AuthClientSecretBasic:
		req.SetBasicAuth(url.QueryEscape(s.clientID), url.QueryEscape(s.secret.Reveal()))
	case AuthClientSecretPost:
		form.Set("client_id", s.clientID)
		form.Set("client_secret", s.secret.Reveal())
	case AuthPrivateKeyJWT:
		assertion, err := signClientAssertion(s.privateKey, s.keyID, s.clientID, s.tokenURL, s.now(), s.assertionTTL)
		if err != nil {
			return nil, err
		}
		form.Set("client_id", s.clientID)
		form.Set("client_assertion_type", clientAssertionTypeJWT)
		form.Set("client_assertion", assertion)
	}
	encoded := []byte(form.Encode())
	attemptCtx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()
	req = req.WithContext(attemptCtx)
	req.Body = io.NopCloser(bytes.NewReader(encoded))
	req.ContentLength = int64(len(encoded))
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	req.Header.Set("Accept", "application/json")
	req.Header.Set(headerUserAgent, s.userAgent)
	req.Header.Set(headerRequestID, requestID)

	resp, err := s.httpc.Do(req)
	if err != nil {
		return nil, &NetworkError{Method: http.MethodPost, Path: path, RequestID: requestID, Err: err}
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(io.LimitReader(resp.Body, maxErrorBodyBytes))
	if err != nil {
		return nil, &NetworkError{Method: http.MethodPost, Path: path, RequestID: requestID, Err: err}
	}
	if resp.StatusCode/100 != 2 {
		return nil, newAPIError(resp, body, http.MethodPost, path, requestID, true)
	}
	return body, nil
}

func retryAfterOf(err error) time.Duration {
	var apiErr *APIError
	if errors.As(err, &apiErr) {
		return apiErr.RetryAfter
	}
	return 0
}
