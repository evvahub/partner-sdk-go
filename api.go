package evvapartner

import (
	"context"
	"errors"
	"io"
	"net/url"
)

// The methods are GENERATED (api_gen.go, tools/gencontract), so the Go, TypeScript, Python and PHP SDKs offer the same
// operations under the same operationIds.
//
// Every method goes through the client's one request loop: the bearer token (renewed and re-authenticated once on a
// 401), an X-Request-Id, an Idempotency-Key on every mutation (WithIdempotencyKey to pin it, WithoutIdempotencyKey to
// opt out — such a call is never retried), retries of safe calls and keyed mutations with full-jitter backoff that
// honours Retry-After, and typed errors (*RateLimitedError, *ApprovalRequiredError, *NotFoundError, …).
//
// Arguments, in order: the context, the path parameters as the path names them, a *model.<Op>Params for the query
// string (nil for none), the request body (a model type), then RequestOptions. A conditional operation answers 202
// APPROVAL_REQUIRED as *ApprovalRequiredError until a person approved it; re-send with WithApprovalID.
//
// Two operations of the table have no generated method: issueToken and revokeToken are the TokenSource's
// (ClientCredentialsTokenSource.Token / Revoke). fetchMediaAssetBytes streams bytes and is FetchMediaAssetBytes below.
type API struct{ c *Client }

// FetchMediaAssetBytes — Redeem a fetch grant: the rendition's bytes, streamed by the API. grant is the `grant` of a
// MediaFetchGrant's url (API.CreateMediaFetchGrant); it is redeemed with the SAME credential that obtained it, so —
// unlike a storage URL — this request carries the bearer token. The caller closes the reader. 403
// MEDIA_FETCH_GRANT_INVALID for any grant refusal (malformed, expired, another principal's).
func (a *API) FetchMediaAssetBytes(ctx context.Context, creatorID, mediaAssetID, grant string, opts ...RequestOption) (io.ReadCloser, error) {
	if grant == "" {
		return nil, errors.New("evvapartner: grant is required")
	}
	path, err := buildPath(opFetchMediaAssetBytes.Path, "creatorId", creatorID, "mediaAssetId", mediaAssetID)
	if err != nil {
		return nil, err
	}
	var sink streamSink
	if _, err := a.c.call(ctx, opFetchMediaAssetBytes, path, url.Values{"grant": {grant}}, nil, &sink, opts); err != nil {
		return nil, err
	}
	if sink.Body == nil {
		return io.NopCloser(eofReader{}), nil
	}
	return sink.Body, nil
}

type eofReader struct{}

func (eofReader) Read([]byte) (int, error) { return 0, io.EOF }
