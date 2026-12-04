package evvapartner

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"
)

// dispatcher runs the application's handler for one event at a time, skipping events the DedupStore has seen and
// marking them after the handler succeeded. The realtime client and the feed consumer of one EventStream share a
// dispatcher, so an event delivered by both is handled once and never concurrently with itself.
type dispatcher struct {
	handler EventHandler
	dedup   DedupStore
	ttl     time.Duration
	logger  *slog.Logger
	mu      sync.Mutex
}

func newDispatcher(handler EventHandler, dedup DedupStore, ttl time.Duration, logger *slog.Logger) *dispatcher {
	if dedup == nil {
		dedup = NewMemoryDedupStore(0)
	}
	if ttl <= 0 {
		ttl = DefaultDedupTTL
	}
	return &dispatcher{handler: handler, dedup: dedup, ttl: ttl, logger: logger}
}

// deliver runs the handler once unless ev was already handled. skipped reports a duplicate.
func (d *dispatcher) deliver(ctx context.Context, ev *Event) (skipped bool, err error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if ev.EventID != "" {
		seen, err := d.dedup.Seen(ctx, ev.EventID)
		if err != nil {
			// At-least-once: an unreadable dedup store means "maybe new", never "skip".
			d.logger.Warn("evvapartner: dedup lookup failed; handling the event", slog.String("eventId", ev.EventID), slog.String("error", err.Error()))
		} else if seen {
			return true, nil
		}
	}
	if err := callHandler(ctx, d.handler, ev); err != nil {
		return false, err
	}
	if ev.EventID != "" {
		if err := d.dedup.Mark(ctx, ev.EventID, d.ttl); err != nil {
			d.logger.Warn("evvapartner: dedup mark failed; the event may be handled again", slog.String("eventId", ev.EventID), slog.String("error", err.Error()))
		}
	}
	return false, nil
}

// callHandler turns a panicking handler into an error, so one bad event cannot kill a long-running consumer.
func callHandler(ctx context.Context, h EventHandler, ev *Event) (err error) {
	defer func() {
		if p := recover(); p != nil {
			err = fmt.Errorf("evvapartner: event handler panicked: %v", p)
		}
	}()
	return h(ctx, ev)
}

// graceContext returns a context for an in-flight handler: it is NOT canceled when parent is, until grace has passed
// after that — so a shutdown lets the handler finish instead of interrupting it half-way.
func graceContext(parent context.Context, grace time.Duration) (context.Context, context.CancelFunc) {
	ctx, cancel := context.WithCancel(context.WithoutCancel(parent))
	var (
		mu    sync.Mutex
		timer *time.Timer
	)
	stop := context.AfterFunc(parent, func() {
		mu.Lock()
		defer mu.Unlock()
		timer = time.AfterFunc(grace, cancel)
	})
	return ctx, func() {
		stop()
		mu.Lock()
		if timer != nil {
			timer.Stop()
		}
		mu.Unlock()
		cancel()
	}
}

// errStopped means a consumer was asked to stop before an event could be completed; the event is not acknowledged.
var errStopped = errors.New("evvapartner: stopped")

// HandlerError is returned by a consumer whose handler kept failing for one event and no OnPoison hook decided to skip
// it. The event was NOT acknowledged: it is delivered again when the consumer restarts.
type HandlerError struct {
	EventID  string
	Type     string
	Attempts int
	Err      error
}

func (e *HandlerError) Error() string {
	return fmt.Sprintf("evvapartner: handler failed %d times for event %s (%s): %v", e.Attempts, e.EventID, e.Type, e.Err)
}

// Unwrap returns the handler's last error.
func (e *HandlerError) Unwrap() error { return e.Err }

// catchUpGate holds realtime deliveries while the durable feed is being caught up, so that events are handled in feed
// order: the realtime events that arrived meanwhile are, by then, duplicates the dedup store skips.
//
// request() closes the gate and bumps a generation; a catch-up records the generation it started at and reopens the
// gate only if no further request came in while it ran — otherwise it runs again first.
type catchUpGate struct {
	mu        sync.Mutex
	open      chan struct{} // closed while the gate is open
	requested uint64
}

func newCatchUpGate() *catchUpGate {
	g := &catchUpGate{open: make(chan struct{})}
	close(g.open)
	return g
}

func (g *catchUpGate) request() {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.requested++
	select {
	case <-g.open:
		g.open = make(chan struct{}) // was open: close it
	default:
	}
}

func (g *catchUpGate) begin() uint64 {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.requested
}

// finish reopens the gate if nothing was requested since begin returned gen, and reports whether it did.
func (g *catchUpGate) finish(gen uint64) bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.requested != gen {
		return false
	}
	select {
	case <-g.open:
	default:
		close(g.open)
	}
	return true
}

// release opens the gate unconditionally (shutdown).
func (g *catchUpGate) release() {
	g.mu.Lock()
	defer g.mu.Unlock()
	select {
	case <-g.open:
	default:
		close(g.open)
	}
}

func (g *catchUpGate) wait(ctx context.Context) error {
	g.mu.Lock()
	ch := g.open
	g.mu.Unlock()
	select {
	case <-ch:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
