// Package evvapartner is the server-side Go SDK for the EVVA Partner API.
//
// It is meant for a partner's BACKEND: it holds an application's OAuth client credentials and must never be shipped to
// a browser or a mobile app.
//
// What the SDK does for you:
//
//   - OAuth 2.0 client_credentials with client_secret_basic, client_secret_post or private_key_jwt (RS256/ES256),
//     token caching, proactive single-flight renewal and one re-authentication on a 401;
//   - an HTTP layer with typed errors (use errors.As), X-Request-Id on every call, automatic Idempotency-Key on every
//     mutation, and retries ONLY for safe methods and for mutations that carry an Idempotency-Key, with exponential
//     backoff, full jitter and Retry-After;
//   - typed resource methods with cursor pagination (Pager, and iter.Seq2 iterators);
//   - a durable events feed consumer with pluggable CheckpointStore and DedupStore (in-memory for tests, file-based for
//     a single durable instance, or your own database);
//   - a realtime client speaking the platform's existing frame protocol over WebSocket (WebTransport is available in
//     the separate module go.evvahub.com/partner/evvawt), acking only after your handler
//     returned, reconnecting with resume, and falling back to the durable feed whenever a gap is possible;
//   - Standard Webhooks signature verification.
//
// Endpoint paths and field names live in contract.go.
//
// The import path ends in "go" while the package is named evvapartner:
//
//	import evvapartner "go.evvahub.com/partner"
package evvapartner
