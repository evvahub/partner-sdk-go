package evvapartner

import (
	"log/slog"
	"net/http"
	"strings"
)

const redacted = "[REDACTED]"

// Secret holds a credential. Printing it with fmt, logging it with log/slog or marshalling it to JSON yields
// "[REDACTED]"; call Reveal to obtain the value.
type Secret string

// String redacts the secret.
func (Secret) String() string { return redacted }

// GoString redacts the secret for %#v.
func (Secret) GoString() string { return `"` + redacted + `"` }

// LogValue redacts the secret for log/slog.
func (Secret) LogValue() slog.Value { return slog.StringValue(redacted) }

// MarshalJSON redacts the secret.
func (Secret) MarshalJSON() ([]byte, error) { return []byte(`"` + redacted + `"`), nil }

// Reveal returns the secret value. Use it only to put the value on the wire.
func (s Secret) Reveal() string { return string(s) }

// tokenPrefixes are the typed prefixes of application access tokens. They are shown in redacted form because they say
// which environment a token belongs to, which is useful in a log and is not secret. The token itself is opaque: the SDK
// never parses it.
var tokenPrefixes = []string{"evpa_live_", "evpa_test_"}

// RedactToken returns a form of an access token that is safe to log: its environment prefix, if any, and nothing
// else.
func RedactToken(token string) string {
	if token == "" {
		return ""
	}
	for _, p := range tokenPrefixes {
		if strings.HasPrefix(token, p) {
			return p + redacted
		}
	}
	return redacted
}

// sensitiveHeaders are never logged verbatim.
var sensitiveHeaders = map[string]bool{
	"Authorization":       true,
	"Proxy-Authorization": true,
	"Cookie":              true,
	"Set-Cookie":          true,
	"Webhook-Signature":   true,
}

// RedactHeaders returns a copy of h with credential-bearing headers replaced by "[REDACTED]".
func RedactHeaders(h http.Header) http.Header {
	out := make(http.Header, len(h))
	for k, v := range h {
		if sensitiveHeaders[http.CanonicalHeaderKey(k)] {
			out[k] = []string{redacted}
			continue
		}
		out[k] = append([]string(nil), v...)
	}
	return out
}
