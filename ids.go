package evvapartner

import (
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"regexp"
	"strconv"
	"sync/atomic"
)

// NewIdempotencyKey returns a random UUID v4 suitable for the Idempotency-Key header.
//
// Every mutation gets one automatically. Create your own — and store it next to your own record before calling — when
// the same LOGICAL send may be retried by a different process, for example after a crash: the server then recognises
// the retry. A key derived from your own message id works too.
func NewIdempotencyKey() string { return newUUIDv4() }

func newUUIDv4() string {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		// crypto/rand failing means the platform has no entropy source; nothing secure can be done without one.
		panic(fmt.Sprintf("evvapartner: crypto/rand failed: %v", err))
	}
	b[6] = (b[6] & 0x0f) | 0x40
	b[8] = (b[8] & 0x3f) | 0x80
	var out [36]byte
	hex.Encode(out[0:8], b[0:4])
	out[8] = '-'
	hex.Encode(out[9:13], b[4:6])
	out[13] = '-'
	hex.Encode(out[14:18], b[6:8])
	out[18] = '-'
	hex.Encode(out[19:23], b[8:10])
	out[23] = '-'
	hex.Encode(out[24:36], b[10:16])
	return string(out[:])
}

// requestIDPattern is the kernel's REQUEST_ID_PATTERN: the API adopts a client X-Request-Id that matches it and mints
// its own otherwise.
var requestIDPattern = regexp.MustCompile(`^[A-Za-z0-9._-]{1,128}$`)

// ONE X-Request-Id per logical call, reused by every retry, so the attempts group under one id in the platform's logs
// (aligned with the TypeScript SDK).

// frameIDs mints per-connection realtime frame ids. They only correlate a response with its request within one
// connection (FRAME_ID_PATTERN: 1-64 chars of [A-Za-z0-9._-]).
type frameIDs struct{ n atomic.Uint64 }

func (f *frameIDs) next() string { return "c-" + strconv.FormatUint(f.n.Add(1), 10) }
