package evvapartner

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"os"
	"regexp"
	"strings"
	"time"

	"go.evvahub.com/partner/model"
)

// MediaService lists, uploads and downloads a creator's media.
type MediaService struct{ c *Client }

// ListAssets walks a creator's media (skip + take; ListOptions.Cursor is the decimal skip). For the Vault view with its
// library, kind, tag and album filters use Client.API.ListMediaAssets with model.ListMediaAssetsParams.
func (s *MediaService) ListAssets(creatorID string, opts *ListOptions) *Pager[MediaAsset] {
	path, err := buildPath(opListMediaAssets.Path, "creatorId", creatorID)
	if err != nil {
		return errPager[MediaAsset](err)
	}
	return offsetPager[MediaAsset](s.c, path, opts)
}

// UploadInput describes one file to upload.
type UploadInput struct {
	// Kind is the media kind the API expects (e.g. "image", "video").
	Kind string
	// MimeType is the file's content type, e.g. "image/jpeg".
	MimeType string
	// Size is the exact byte length of Body. Required: the API sizes the upload session before any byte is sent.
	Size int64
	// SHA256 is the hex SHA-256 of the bytes. When empty the SDK computes it: by reading Body once and seeking back if
	// Body is an io.Seeker, otherwise by spooling Body to a temporary file (removed afterwards). Either way the bytes
	// are STREAMED; the file is never held in memory.
	SHA256 string
	// Body supplies the bytes.
	Body io.Reader
	// Library is "public" (default) or "private" (archived after finalize).
	Library string
	// SinglePart turns the automatic multipart upload off. By default Upload declares that it can upload in parts
	// (supportsResumable): for a file at or above the deployment's part size the API answers a MULTIPART session and
	// Upload sends it part by part — part URLs signed in batches of 64, each part (exactly the session's part size, the
	// last one shorter) held in memory one at a time so a failed part is retried even from a single-pass Body, the
	// session aborted on any failure. Below the part size the API answers a single PUT either way.
	SinglePart bool
}

var sha256Hex = regexp.MustCompile(`^[0-9a-f]{64}$`)

type uploadSessionEnvelope struct {
	UploadSession struct {
		ID        string     `json:"id"`
		ExpiresAt *time.Time `json:"expiresAt"`
	} `json:"uploadSession"`
	Upload struct {
		Method       string            `json:"method"`
		URL          string            `json:"url"`
		Headers      map[string]string `json:"headers"`
		ExpiresInSec int               `json:"expiresInSec"`
		// MULTIPART sessions only.
		PartSizeBytes int64 `json:"partSizeBytes"`
		PartCount     int   `json:"partCount"`
	} `json:"upload"`
}

// Upload methods of a session (UploadSessionCreated.upload.method).
const (
	uploadMethodPut       = "PUT"
	uploadMethodMultipart = "MULTIPART"
	// signPartsBatch is how many part URLs one signUploadParts call asks for.
	signPartsBatch = 64
	// partURLMargin: a part URL that expires sooner than this is signed again before its PUT.
	partURLMargin = 5 * time.Second
)

type finalizeEnvelope struct {
	Asset    UploadedAsset `json:"asset"`
	Replayed bool          `json:"replayed"`
}

// Upload creates an upload session, sends the bytes to storage — one PUT, or part by part for a MULTIPART session
// (automatically for a large file) — and finalizes the session. The returned asset is usually still being processed (Status);
// WaitForMediaAsset polls it to a settled status, and it can be attached once the platform has cleared it.
//
// The storage PUTs carry no Authorization header: the bearer token never leaves for the storage provider.
func (s *MediaService) Upload(ctx context.Context, creatorID string, in UploadInput) (*UploadedAsset, error) {
	if in.Body == nil || in.Size <= 0 || in.Kind == "" || in.MimeType == "" {
		return nil, errors.New("evvapartner: Upload needs Kind, MimeType, a positive Size and a Body")
	}
	createPath, err := buildPath(opCreateUploadSession.Path, "creatorId", creatorID)
	if err != nil {
		return nil, err
	}

	body, cleanup, err := prepareUploadBody(&in)
	if err != nil {
		return nil, err
	}
	defer cleanup()

	library := in.Library
	if library == "" {
		library = "public"
	}
	create := map[string]any{"kind": in.Kind, "mimeType": in.MimeType, "sizeBytes": in.Size, "sha256": in.SHA256, "library": library}
	if !in.SinglePart {
		create["supportsResumable"] = true
	}
	var session uploadSessionEnvelope
	if _, err := s.c.call(ctx, opCreateUploadSession, createPath, nil, create, &session, nil); err != nil {
		return nil, err
	}
	if session.UploadSession.ID == "" {
		return nil, errors.New("evvapartner: upload session has no id")
	}
	switch {
	case strings.EqualFold(session.Upload.Method, uploadMethodPut) && session.Upload.URL != "":
		if err := s.putBytes(ctx, session.Upload.URL, session.Upload.Headers, body, in.Size); err != nil {
			return nil, err
		}
	case strings.EqualFold(session.Upload.Method, uploadMethodMultipart):
		if err := s.uploadParts(ctx, creatorID, session.UploadSession.ID, session.Upload.PartSizeBytes, session.Upload.PartCount, body, in.Size); err != nil {
			// The session is given up so its storage is released at once; a failed abort only leaves it to expire.
			abortCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
			_ = s.c.API.AbortUploadSession(abortCtx, creatorID, session.UploadSession.ID)
			cancel()
			return nil, err
		}
	default:
		return nil, fmt.Errorf("evvapartner: unsupported upload method %q", session.Upload.Method)
	}

	finalizePath, err := buildPath(opFinalizeUploadSession.Path, "creatorId", creatorID, "uploadSessionId", session.UploadSession.ID)
	if err != nil {
		return nil, err
	}
	var fin finalizeEnvelope
	if _, err := s.c.call(ctx, opFinalizeUploadSession, finalizePath, nil, map[string]any{"library": library}, &fin, nil); err != nil {
		return nil, err
	}
	return &fin.Asset, nil
}

// uploadParts sends a MULTIPART session: parts 1..count in order, each exactly partSize bytes but the last, read from
// body into memory one at a time (so a failed PUT of a part is retried by putBytes even from a single-pass body). Part
// URLs are signed in batches of signPartsBatch and signed again when one is about to expire — re-signing and re-sending
// a part is a retry; finalize is the authority on what landed. Parts are PUT with no extra headers.
func (s *MediaService) uploadParts(ctx context.Context, creatorID, sessionID string, partSize int64, count int, body io.Reader, size int64) error {
	if partSize < 1 || count < 1 || int64(count-1)*partSize >= size || int64(count)*partSize < size {
		return fmt.Errorf("evvapartner: invalid MULTIPART layout: %d parts of %d bytes for %d bytes", count, partSize, size)
	}
	type signed struct {
		url      string
		deadline time.Time
	}
	urls := map[int]signed{}
	buf := make([]byte, partSize)
	for n := 1; n <= count; n++ {
		length := partSize
		if n == count {
			length = size - int64(count-1)*partSize
		}
		part := buf[:length]
		if _, err := io.ReadFull(body, part); err != nil {
			return fmt.Errorf("evvapartner: reading upload part %d: %w", n, err)
		}
		u, ok := urls[n]
		if !ok || time.Until(u.deadline) < partURLMargin {
			batch := make([]int64, 0, signPartsBatch)
			for k := n; k <= count && len(batch) < signPartsBatch; k++ {
				batch = append(batch, int64(k))
			}
			out, err := s.c.API.SignUploadParts(ctx, creatorID, sessionID, model.SignUploadPartsRequest{PartNumbers: batch})
			if err != nil {
				return err
			}
			now := time.Now()
			for _, p := range out.Parts {
				ttl := time.Duration(p.ExpiresInSec) * time.Second
				if ttl <= 0 {
					ttl = time.Minute
				}
				urls[int(p.PartNumber)] = signed{url: p.URL, deadline: now.Add(ttl)}
			}
			if u, ok = urls[n]; !ok || u.url == "" {
				return fmt.Errorf("evvapartner: signUploadParts returned no URL for part %d", n)
			}
		}
		if err := s.putBytes(ctx, u.url, nil, &rewindable{rs: bytes.NewReader(part)}, length); err != nil {
			return fmt.Errorf("evvapartner: upload part %d: %w", n, err)
		}
	}
	return nil
}

// prepareUploadBody makes sure in.SHA256 is known and returns a reader positioned at the first byte. When the body
// is re-readable (an io.ReadSeeker, or the spool file) the returned reader can be rewound for a retried PUT.
func prepareUploadBody(in *UploadInput) (io.Reader, func(), error) {
	noop := func() {}
	in.SHA256 = strings.ToLower(in.SHA256)
	if in.SHA256 != "" {
		if !sha256Hex.MatchString(in.SHA256) {
			return nil, noop, errors.New("evvapartner: SHA256 must be 64 hex characters")
		}
		if rs, ok := in.Body.(io.ReadSeeker); ok {
			start, err := rs.Seek(0, io.SeekCurrent)
			if err == nil {
				return &rewindable{rs: rs, start: start}, noop, nil
			}
		}
		return in.Body, noop, nil
	}
	if rs, ok := in.Body.(io.ReadSeeker); ok {
		start, err := rs.Seek(0, io.SeekCurrent)
		if err != nil {
			return nil, noop, err
		}
		h := sha256.New()
		n, err := io.Copy(h, rs)
		if err != nil {
			return nil, noop, fmt.Errorf("evvapartner: hashing upload: %w", err)
		}
		if n != in.Size {
			return nil, noop, fmt.Errorf("evvapartner: Size is %d but the body has %d bytes", in.Size, n)
		}
		if _, err := rs.Seek(start, io.SeekStart); err != nil {
			return nil, noop, err
		}
		in.SHA256 = hex.EncodeToString(h.Sum(nil))
		return &rewindable{rs: rs, start: start}, noop, nil
	}
	f, err := os.CreateTemp("", "evva-upload-*")
	if err != nil {
		return nil, noop, fmt.Errorf("evvapartner: spooling upload: %w", err)
	}
	cleanup := func() {
		_ = f.Close()
		_ = os.Remove(f.Name())
	}
	h := sha256.New()
	n, err := io.Copy(io.MultiWriter(f, h), in.Body)
	if err != nil {
		cleanup()
		return nil, noop, fmt.Errorf("evvapartner: spooling upload: %w", err)
	}
	if n != in.Size {
		cleanup()
		return nil, noop, fmt.Errorf("evvapartner: Size is %d but the body has %d bytes", in.Size, n)
	}
	if _, err := f.Seek(0, io.SeekStart); err != nil {
		cleanup()
		return nil, noop, err
	}
	in.SHA256 = hex.EncodeToString(h.Sum(nil))
	return &rewindable{rs: f, start: 0}, cleanup, nil
}

// rewindable marks a body that can be read again from its start.
type rewindable struct {
	rs    io.ReadSeeker
	start int64
}

func (r *rewindable) Read(p []byte) (int, error) { return r.rs.Read(p) }
func (r *rewindable) rewind() error {
	_, err := r.rs.Seek(r.start, io.SeekStart)
	return err
}

// putBytes streams the body to the presigned URL. A re-readable body is retried on network errors and 5xx within the
// client's RetryPolicy (a PUT of the same bytes to the same URL is idempotent); a one-shot stream is sent once.
func (s *MediaService) putBytes(ctx context.Context, target string, headers map[string]string, body io.Reader, size int64) error {
	rw, canRetry := body.(*rewindable)
	attempts := 1
	if canRetry {
		attempts = s.c.retry.MaxAttempts
	}
	var lastErr error
	for attempt := 1; attempt <= attempts; attempt++ {
		if attempt > 1 {
			if err := rw.rewind(); err != nil {
				return errors.Join(lastErr, err)
			}
			if err := s.c.sleep(ctx, s.c.retry.retryDelay(attempt-1, 0)); err != nil {
				return errors.Join(lastErr, err)
			}
		}
		lastErr = s.putOnce(ctx, target, headers, body, size)
		if lastErr == nil {
			return nil
		}
		var se *storageStatusError
		if errors.As(lastErr, &se) && se.status < 500 {
			return lastErr
		}
		s.c.logger.Debug("evvapartner: upload PUT failed", slog.Int("attempt", attempt), slog.String("error", lastErr.Error()))
	}
	return lastErr
}

type storageStatusError struct{ status int }

func (e *storageStatusError) Error() string {
	return fmt.Sprintf("evvapartner: storage answered HTTP %d", e.status)
}

func (s *MediaService) putOnce(ctx context.Context, target string, headers map[string]string, body io.Reader, size int64) error {
	attemptCtx, cancel := context.WithTimeout(ctx, uploadTimeout(size, s.c.timeout))
	defer cancel()
	counted := &countingReader{r: body}
	req, err := http.NewRequestWithContext(attemptCtx, http.MethodPut, target, io.NopCloser(counted))
	if err != nil {
		return fmt.Errorf("evvapartner: building upload request: %w", err)
	}
	req.ContentLength = size
	for k, v := range headers {
		if apiCredentialHeaders[http.CanonicalHeaderKey(k)] {
			continue
		}
		req.Header.Set(k, v)
	}
	req.Header.Set(headerUserAgent, s.c.userAgent)
	resp, err := s.c.httpc.Do(req)
	if err != nil {
		return &NetworkError{Method: http.MethodPut, Path: "<upload url>", Err: err}
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, maxErrorBodyBytes))
	if resp.StatusCode/100 != 2 {
		return &storageStatusError{status: resp.StatusCode}
	}
	if counted.n != size {
		return fmt.Errorf("evvapartner: sent %d bytes, expected %d", counted.n, size)
	}
	return nil
}

// uploadTimeout scales the per-attempt timeout with the file: at least the client timeout, plus one second per MiB.
func uploadTimeout(size int64, base time.Duration) time.Duration {
	return base + time.Duration(size/(1<<20))*time.Second
}

type countingReader struct {
	r io.Reader
	n int64
}

func (c *countingReader) Read(p []byte) (int, error) {
	n, err := c.r.Read(p)
	c.n += int64(n)
	return n, err
}

// FetchGrant asks for a short-lived, principal-bound grant to fetch ONE rendition of an asset. role is a delivery role
// — thumbnail, preview, display, full, locked_preview, poster, the audio roles, document_file — never `original`; the
// grant is issued only when the creator's own delivery decision serves that rendition.
func (s *MediaService) FetchGrant(ctx context.Context, creatorID, mediaAssetID, role string, opts ...RequestOption) (*FetchGrant, error) {
	if role == "" {
		return nil, errors.New("evvapartner: a fetch grant names a delivery role (thumbnail, preview, display, full, …)")
	}
	out, err := s.c.API.CreateMediaFetchGrant(ctx, creatorID, mediaAssetID, model.CreateMediaFetchGrantRequest{Role: role}, opts...)
	if err != nil {
		return nil, err
	}
	if out.URL == "" {
		return nil, errors.New("evvapartner: fetch grant has no url")
	}
	return out, nil
}

// Download obtains a fetch grant for role and streams the rendition's bytes. The caller must Close the reader.
//
// The grant is redeemed at the API's own fetchMediaAssetBytes route WITH THE SAME CREDENTIAL that obtained it (the
// grant names this principal, creator and asset; there is no bucket URL) — so this request carries the bearer token,
// to the API origin only: a grant URL pointing anywhere else is refused.
func (s *MediaService) Download(ctx context.Context, creatorID, mediaAssetID, role string) (io.ReadCloser, error) {
	grant, err := s.FetchGrant(ctx, creatorID, mediaAssetID, role)
	if err != nil {
		return nil, err
	}
	token, err := grantToken(s.c.baseURL, grant.URL)
	if err != nil {
		return nil, err
	}
	return s.c.API.FetchMediaAssetBytes(ctx, creatorID, mediaAssetID, token)
}

// grantToken extracts the `grant` of a fetch-grant URL: a path on the API (`/partner/v1/…/bytes?grant=…`) or an
// absolute URL on the API's own origin. Anything else would send the bearer token to a third party — refused.
func grantToken(base *url.URL, raw string) (string, error) {
	u, err := url.Parse(raw)
	if err != nil {
		return "", fmt.Errorf("evvapartner: invalid fetch-grant url: %w", err)
	}
	if u.IsAbs() && (!strings.EqualFold(u.Scheme, base.Scheme) || !strings.EqualFold(u.Host, base.Host)) {
		return "", errors.New("evvapartner: the fetch-grant url is not on the API origin; refusing to send the credential there")
	}
	token := u.Query().Get("grant")
	if token == "" {
		return "", errors.New("evvapartner: the fetch-grant url carries no grant")
	}
	return token, nil
}

// apiCredentialHeaders are the API's own request headers, never forwarded to object storage whatever an upload target
// lists (the bearer token must not leave the API). The storage headers an upload target names — Content-Type among
// them — are sent as given.
var apiCredentialHeaders = map[string]bool{
	headerAuthorization:  true,
	headerIdempotencyKey: true,
	headerRequestID:      true,
	headerApprovalID:     true,
}
