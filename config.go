package evvapartner

import (
	"context"
	"crypto"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/url"
	"os"
	"strings"
	"time"
)

// AuthMethod selects how the application authenticates at the token endpoint.
type AuthMethod string

const (
	// AuthClientSecretBasic sends client_id and client_secret in an HTTP Basic header. Default when a ClientSecret is
	// configured.
	AuthClientSecretBasic AuthMethod = "client_secret_basic"
	// AuthClientSecretPost sends client_id and client_secret in the form body.
	AuthClientSecretPost AuthMethod = "client_secret_post"
	// AuthPrivateKeyJWT signs a short-lived JWT assertion with the application's private key (RFC 7523). Default
	// when a PrivateKey is configured. Nothing secret crosses the wire.
	AuthPrivateKeyJWT AuthMethod = "private_key_jwt"
)

// Config configures a Client. Only BaseURL, ClientID and one credential are required.
//
// Config implements fmt.Stringer, fmt.GoStringer and slog.LogValuer so that printing or logging it never reveals the
// secret or the private key.
type Config struct {
	// BaseURL is the API origin, for example https://api.example.com. Paths such as /partner/v1/... are appended.
	BaseURL string
	// ClientID is the application's OAuth client id.
	ClientID string
	// ClientSecret is the application's client secret (client_secret_basic / client_secret_post).
	ClientSecret Secret
	// PrivateKey signs private_key_jwt assertions: *rsa.PrivateKey (RS256, ≥ 2048 bits), *ecdsa.PrivateKey on P-256
	// (ES256), or any crypto.Signer with such a public key (for example a KMS- or HSM-backed signer).
	PrivateKey crypto.Signer
	// KeyID is the `kid` header of the assertion — the id under which the public key was registered.
	KeyID string
	// AuthMethod overrides the method inferred from the credential.
	AuthMethod AuthMethod
	// AssertionTTL is the lifetime of a private_key_jwt assertion. Default 60s; capped at 5 minutes.
	AssertionTTL time.Duration
	// Scopes optionally narrows the token to a subset of the application's scopes.
	Scopes []string
	// TokenURL overrides the token endpoint. Default: BaseURL + /partner/v1/oauth/token. It is also the `aud` claim
	// of private_key_jwt assertions.
	TokenURL string
	// TokenRefreshBefore renews a token this long before it expires. Default 60s, at most half the token lifetime.
	TokenRefreshBefore time.Duration

	// HTTPClient is used for every API call. Default: a client with no cookie jar and no global timeout (each attempt
	// is bounded by Timeout instead). Never give it a cookie jar: the SDK authenticates with bearer tokens only.
	HTTPClient *http.Client
	// Timeout bounds one HTTP attempt. Default 30s. The caller's context bounds the whole call including retries.
	Timeout time.Duration
	// Retry configures automatic retries. The zero value means the defaults (see RetryPolicy).
	Retry RetryPolicy
	// UserAgent is appended to the SDK's own product token, e.g. "my-crm/2.3".
	UserAgent string
	// Logger receives structured diagnostics. Secrets and tokens are never logged. Default: discard.
	Logger *slog.Logger
	// TokenSource replaces the built-in client_credentials token source (advanced; tests, custom caching).
	TokenSource TokenSource

	// now and sleep are test seams.
	now   func() time.Time
	sleep func(ctx context.Context, d time.Duration) error
}

// String redacts the credential.
func (c Config) String() string {
	return fmt.Sprintf("evvapartner.Config{BaseURL:%q ClientID:%q AuthMethod:%q ClientSecret:%s PrivateKey:%s KeyID:%q}",
		c.BaseURL, c.ClientID, c.AuthMethod, redactedIfSet(c.ClientSecret != ""), redactedIfSet(c.PrivateKey != nil), c.KeyID)
}

// GoString redacts the credential for %#v.
func (c Config) GoString() string { return c.String() }

// LogValue redacts the credential for log/slog.
func (c Config) LogValue() slog.Value {
	return slog.GroupValue(
		slog.String("baseUrl", c.BaseURL),
		slog.String("clientId", c.ClientID),
		slog.String("authMethod", string(c.AuthMethod)),
		slog.String("clientSecret", redactedIfSet(c.ClientSecret != "")),
		slog.String("privateKey", redactedIfSet(c.PrivateKey != nil)),
	)
}

func redactedIfSet(set bool) string {
	if set {
		return redacted
	}
	return "<unset>"
}

// Environment variable names read by ConfigFromEnv.
const (
	EnvBaseURL        = "EVVA_BASE_URL"
	EnvClientID       = "EVVA_CLIENT_ID"
	EnvClientSecret   = "EVVA_CLIENT_SECRET"
	EnvPrivateKeyFile = "EVVA_PRIVATE_KEY_FILE"
	EnvPrivateKey     = "EVVA_PRIVATE_KEY"
	EnvKeyID          = "EVVA_KEY_ID"
	EnvAuthMethod     = "EVVA_AUTH_METHOD"
	EnvScopes         = "EVVA_SCOPES"
)

// ConfigFromEnv builds a Config from EVVA_* environment variables: EVVA_BASE_URL, EVVA_CLIENT_ID and either
// EVVA_CLIENT_SECRET or a PEM private key (EVVA_PRIVATE_KEY_FILE, or EVVA_PRIVATE_KEY holding the PEM itself) with
// EVVA_KEY_ID. EVVA_AUTH_METHOD and EVVA_SCOPES (space-separated) are optional.
func ConfigFromEnv() (Config, error) {
	cfg := Config{
		BaseURL:      os.Getenv(EnvBaseURL),
		ClientID:     os.Getenv(EnvClientID),
		ClientSecret: Secret(os.Getenv(EnvClientSecret)),
		KeyID:        os.Getenv(EnvKeyID),
		AuthMethod:   AuthMethod(os.Getenv(EnvAuthMethod)),
		Scopes:       strings.Fields(os.Getenv(EnvScopes)),
	}
	var pemBytes []byte
	if path := os.Getenv(EnvPrivateKeyFile); path != "" {
		b, err := os.ReadFile(path)
		if err != nil {
			return Config{}, fmt.Errorf("evvapartner: reading %s: %w", EnvPrivateKeyFile, err)
		}
		pemBytes = b
	} else if inline := os.Getenv(EnvPrivateKey); inline != "" {
		pemBytes = []byte(inline)
	}
	if pemBytes != nil {
		key, err := ParsePrivateKeyPEM(pemBytes)
		if err != nil {
			return Config{}, err
		}
		cfg.PrivateKey = key
	}
	if cfg.BaseURL == "" || cfg.ClientID == "" {
		return Config{}, fmt.Errorf("evvapartner: %s and %s are required", EnvBaseURL, EnvClientID)
	}
	return cfg, nil
}

// resolvedAuthMethod infers the method from the credential when none was set, and checks the two agree.
func (c Config) resolvedAuthMethod() (AuthMethod, error) {
	m := c.AuthMethod
	if m == "" {
		switch {
		case c.PrivateKey != nil:
			m = AuthPrivateKeyJWT
		case c.ClientSecret != "":
			m = AuthClientSecretBasic
		default:
			return "", errors.New("evvapartner: no credential: set ClientSecret or PrivateKey")
		}
	}
	switch m {
	case AuthClientSecretBasic, AuthClientSecretPost:
		if c.ClientSecret == "" {
			return "", fmt.Errorf("evvapartner: %s requires ClientSecret", m)
		}
	case AuthPrivateKeyJWT:
		if c.PrivateKey == nil {
			return "", errors.New("evvapartner: private_key_jwt requires PrivateKey")
		}
		if _, err := assertionAlgorithm(c.PrivateKey); err != nil {
			return "", err
		}
	default:
		return "", fmt.Errorf("evvapartner: unknown AuthMethod %q", m)
	}
	return m, nil
}

// parseBaseURL validates BaseURL: absolute http(s), no query or fragment. Plain http is accepted only for loopback
// hosts (local development and tests): a bearer token must never cross a network unencrypted.
func parseBaseURL(raw string) (*url.URL, error) {
	if raw == "" {
		return nil, errors.New("evvapartner: BaseURL is required")
	}
	u, err := url.Parse(strings.TrimRight(raw, "/"))
	if err != nil {
		return nil, fmt.Errorf("evvapartner: invalid BaseURL: %w", err)
	}
	if u.Host == "" || (u.Scheme != "https" && u.Scheme != "http") {
		return nil, fmt.Errorf("evvapartner: BaseURL must be an absolute https URL, got %q", raw)
	}
	if u.Scheme == "http" && !isLoopbackHost(u.Hostname()) {
		return nil, fmt.Errorf("evvapartner: BaseURL must use https (plain http is allowed for loopback only), got %q", raw)
	}
	if u.RawQuery != "" || u.Fragment != "" {
		return nil, errors.New("evvapartner: BaseURL must not carry a query or fragment")
	}
	return u, nil
}

func isLoopbackHost(host string) bool {
	switch host {
	case "localhost", "127.0.0.1", "::1":
		return true
	}
	return strings.HasPrefix(host, "127.")
}
