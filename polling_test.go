package evvapartner

import (
	"context"
	"errors"
	"reflect"
	"testing"
	"time"
)

// fakePollClock: sleep advances the clock and records every wait; nothing really waits.
type fakePollClock struct {
	now   time.Time
	waits []time.Duration
}

func (f *fakePollClock) opts(random float64, o PollOptions) PollOptions {
	o.random = func() float64 { return random }
	o.now = func() time.Time { return f.now }
	o.sleep = func(ctx context.Context, d time.Duration) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		f.waits = append(f.waits, d)
		f.now = f.now.Add(d)
		return nil
	}
	return o
}

func TestWaitForBacksOffWithFullJitterUnderA30sCeiling(t *testing.T) {
	clock := &fakePollClock{now: time.Unix(0, 0)}
	calls := 0
	got, err := WaitFor(context.Background(), func(context.Context) (string, error) {
		calls++
		if calls == 8 {
			return "READY", nil
		}
		return "PROCESSING", nil
	}, func(s string) bool { return s == "READY" }, clock.opts(1, PollOptions{}))
	want := []time.Duration{time.Second, 2 * time.Second, 4 * time.Second, 8 * time.Second, 16 * time.Second, 30 * time.Second, 30 * time.Second}
	if err != nil || got != "READY" || !reflect.DeepEqual(clock.waits, want) {
		t.Fatalf("got %q %v, waits %v", got, err, clock.waits)
	}
}

func TestWaitForIsNeverATightLoop(t *testing.T) {
	clock := &fakePollClock{now: time.Unix(0, 0)}
	n := 0
	_, _ = WaitFor(context.Background(), func(context.Context) (int, error) { n++; return n, nil }, func(v int) bool { return v == 3 }, clock.opts(0, PollOptions{}))
	if !reflect.DeepEqual(clock.waits, []time.Duration{500 * time.Millisecond, 500 * time.Millisecond}) {
		t.Fatalf("waits %v", clock.waits)
	}
}

func TestWaitForHonoursRetryAfterOn429And503AndStopsOnOtherErrors(t *testing.T) {
	clock := &fakePollClock{now: time.Unix(0, 0)}
	answers := []error{
		&RateLimitedError{&APIError{StatusCode: 429, Code: "RATE_LIMITED", RetryAfter: 7 * time.Second}},
		&ServerError{&APIError{StatusCode: 503, Code: "UNAVAILABLE", RetryAfter: 12 * time.Second}},
		nil,
	}
	i := 0
	got, err := WaitFor(context.Background(), func(context.Context) (string, error) {
		e := answers[i]
		i++
		if e != nil {
			return "", e
		}
		return "DONE", nil
	}, func(s string) bool { return s == "DONE" }, clock.opts(0, PollOptions{}))
	if err != nil || got != "DONE" || !reflect.DeepEqual(clock.waits, []time.Duration{7 * time.Second, 12 * time.Second}) {
		t.Fatalf("got %q %v, waits %v", got, err, clock.waits)
	}
	missing := &NotFoundError{&APIError{StatusCode: 404, Code: "NOT_FOUND"}}
	if _, err := WaitFor(context.Background(), func(context.Context) (string, error) { return "", missing }, func(string) bool { return true }, clock.opts(0, PollOptions{})); !errors.Is(err, missing) {
		t.Fatalf("a 404 did not end the poll: %v", err)
	}
}

func TestWaitForGivesUpPastMaxWaitAndIsCancellable(t *testing.T) {
	clock := &fakePollClock{now: time.Unix(0, 0)}
	last, err := WaitFor(context.Background(), func(context.Context) (string, error) { return "PROCESSING", nil },
		func(string) bool { return false }, clock.opts(1, PollOptions{MaxWait: 10 * time.Second}))
	var total time.Duration
	for _, w := range clock.waits {
		total += w
	}
	if !errors.Is(err, ErrPollTimeout) || last != "PROCESSING" || total > 10*time.Second {
		t.Fatalf("last %q err %v total %s", last, err, total)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := WaitFor(ctx, func(context.Context) (string, error) { return "x", nil }, func(string) bool { return false }, clock.opts(0, PollOptions{})); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled poll: %v", err)
	}
}
