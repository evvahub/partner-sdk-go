package evvapartner

import (
	"context"
	"math/rand/v2"
	"sync/atomic"
	"time"
)

// RetryPolicy configures automatic retries.
//
// WHAT IS RETRIED. Only calls that are safe to repeat: GET/HEAD/OPTIONS, and mutations that carry an Idempotency-Key
// (every mutation does unless WithoutIdempotencyKey was passed). They are retried on network errors, 408, 429, 500,
// 502, 503, 504 and 409 IDEMPOTENCY_IN_PROGRESS. A mutation without a key is never retried: its outcome after a
// failure is unknown, and repeating it could send a message twice.
//
// HOW LONG TO WAIT. Exponential backoff with full jitter — a uniformly random delay in [0, min(MaxDelay,
// BaseDelay·2^(n-1))] before retry n — so that many clients failing together do not retry together. A Retry-After
// from the server is honoured: the SDK waits at least that long. A Retry-After above MaxRetryAfter is not waited for;
// the error is returned so the caller can schedule the work.
type RetryPolicy struct {
	// MaxAttempts is the total number of attempts including the first. Default 4. 1 disables retries.
	MaxAttempts int
	// BaseDelay is the backoff unit. Default 250ms.
	BaseDelay time.Duration
	// MaxDelay caps one computed backoff. Default 20s.
	MaxDelay time.Duration
	// MaxRetryAfter is the longest Retry-After the SDK will wait out by itself. Default 60s.
	MaxRetryAfter time.Duration
}

func (p RetryPolicy) withDefaults() RetryPolicy {
	if p.MaxAttempts <= 0 {
		p.MaxAttempts = 4
	}
	if p.BaseDelay <= 0 {
		p.BaseDelay = 250 * time.Millisecond
	}
	if p.MaxDelay <= 0 {
		p.MaxDelay = 20 * time.Second
	}
	if p.MaxDelay < p.BaseDelay {
		p.MaxDelay = p.BaseDelay
	}
	if p.MaxRetryAfter <= 0 {
		p.MaxRetryAfter = 60 * time.Second
	}
	return p
}

// fullJitter returns a uniformly random delay in [0, min(maxDelay, base·2^(retry-1))]. retry starts at 1.
func fullJitter(retry int, base, maxDelay time.Duration) time.Duration {
	if retry < 1 {
		retry = 1
	}
	ceiling := base
	for i := 1; i < retry && ceiling < maxDelay; i++ {
		ceiling *= 2
	}
	if ceiling > maxDelay {
		ceiling = maxDelay
	}
	if ceiling <= 0 {
		return 0
	}
	return time.Duration(jitterInt64N(int64(ceiling) + 1))
}

// THE BACKOFF CONTRACT every official SDK implements: a retry waits a FULL jitter over min(MaxDelay,
// BaseDelay·2^(n-1)); a server Retry-After (429/503 load shedding, 409 in progress) is a FLOOR plus a full jitter over
// one base step; realtime reconnects — the first one and the one after a 4401 included — are jittered the same way
// (ReconnectBaseDelay/ReconnectMaxDelay), so a mass disconnect does not come back as a storm.

// jitterSource is the RNG of fullJitter: math/rand/v2 by default, swapped (atomically, race-free) by tests to pin the
// contract deterministically.
var jitterSource atomic.Value // func(int64) int64

func jitterInt64N(n int64) int64 {
	if f, ok := jitterSource.Load().(func(int64) int64); ok {
		return f(n)
	}
	return rand.Int64N(n)
}

// retryDelay is the wait before retry n of a call whose last attempt failed with retryAfter (0 when absent).
func (p RetryPolicy) retryDelay(retry int, retryAfter time.Duration) time.Duration {
	if retryAfter > 0 {
		// At least what the server asked for, plus a little jitter so that every client told "in 2s" does not
		// arrive in the same millisecond.
		return retryAfter + fullJitter(1, p.BaseDelay, p.BaseDelay)
	}
	return fullJitter(retry, p.BaseDelay, p.MaxDelay)
}

// sleepCtx waits for d or until ctx is done.
func sleepCtx(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		return ctx.Err()
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}
