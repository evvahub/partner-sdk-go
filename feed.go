package evvapartner

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"sync"
	"time"
)

// FeedConfig configures a FeedConsumer.
type FeedConfig struct {
	// ConsumerID names the checkpoint. Required. Two consumers with the same id must never run at once.
	ConsumerID string
	// Checkpoints persists the position. Required — pass NewMemoryCheckpointStore() only in tests.
	Checkpoints CheckpointStore
	// Dedup skips events already handled. Default: a NON-durable MemoryDedupStore.
	Dedup DedupStore
	// DedupTTL is how long handled ids are remembered. Default DefaultDedupTTL (the feed's retention).
	DedupTTL time.Duration
	// Handler handles each event. Required.
	Handler EventHandler

	// BatchSize is the page size. Default 100.
	BatchSize int
	// PollInterval is the pause after the feed is drained (Run only). Default 2s, ±20% jitter.
	PollInterval time.Duration
	// StartAfter is the cursor to start after when no checkpoint exists. "" starts at the beginning of retention.
	StartAfter string

	// MaxHandlerAttempts is how many times one event is tried before giving up on it. Default 5; the delay between
	// attempts backs off exponentially with jitter.
	MaxHandlerAttempts int
	// OnPoison decides what happens to an event whose handler failed MaxHandlerAttempts times: return nil to skip it
	// (e.g. after writing it to your own dead-letter store) or an error to stop the consumer. When nil the consumer
	// stops with a *HandlerError and the checkpoint stays before the event.
	OnPoison func(ctx context.Context, ev *Event, err error) error
	// OnCursorExpired is called when the checkpoint is older than the feed's retention (410 CURSOR_EXPIRED): events
	// were lost. Resynchronise your state from the REST API, then return the cursor to continue after ("" for the
	// beginning of retention). When nil the consumer stops with the *CursorExpiredError.
	OnCursorExpired func(ctx context.Context, expired *CursorExpiredError) (resetTo string, err error)
	// ShutdownGrace is how long an in-flight handler may keep running after the consumer's context is canceled.
	// Default 30s.
	ShutdownGrace time.Duration

	dispatcher *dispatcher // shared with a realtime client inside an EventStream
}

// FeedConsumer reads the durable events feed (GET /partner/v1/events) with at-least-once semantics:
//
//   - events are handled one at a time, in feed order;
//   - the checkpoint is saved only AFTER an event's handler returned nil, so a crash re-delivers, never skips;
//   - events the DedupStore has seen are skipped (their checkpoint still advances);
//   - a failing handler is retried with backoff; see MaxHandlerAttempts and OnPoison;
//   - 410 CURSOR_EXPIRED is handed to OnCursorExpired;
//   - transient API errors (already retried by the client) keep the consumer alive with backoff;
//   - canceling the context stops it gracefully: the in-flight handler finishes, its checkpoint is saved, Run
//     returns nil.
type FeedConsumer struct {
	c      *Client
	cfg    FeedConfig
	disp   *dispatcher
	logger *slog.Logger

	runMu  sync.Mutex // one Run/CatchUp at a time
	mu     sync.Mutex // guards cursor and loaded
	cursor string
	loaded bool
}

// NewFeedConsumer validates cfg and builds a consumer. Nothing is read until Run or CatchUp.
func (c *Client) NewFeedConsumer(cfg FeedConfig) (*FeedConsumer, error) {
	if cfg.ConsumerID == "" {
		return nil, errors.New("evvapartner: FeedConfig.ConsumerID is required")
	}
	if cfg.Checkpoints == nil {
		return nil, errors.New("evvapartner: FeedConfig.Checkpoints is required (NewMemoryCheckpointStore is not durable)")
	}
	if cfg.Handler == nil && cfg.dispatcher == nil {
		return nil, errors.New("evvapartner: FeedConfig.Handler is required")
	}
	if cfg.BatchSize <= 0 {
		cfg.BatchSize = 100
	}
	if cfg.PollInterval <= 0 {
		cfg.PollInterval = 2 * time.Second
	}
	if cfg.MaxHandlerAttempts <= 0 {
		cfg.MaxHandlerAttempts = 5
	}
	if cfg.ShutdownGrace <= 0 {
		cfg.ShutdownGrace = 30 * time.Second
	}
	disp := cfg.dispatcher
	if disp == nil {
		disp = newDispatcher(cfg.Handler, cfg.Dedup, cfg.DedupTTL, c.logger)
	}
	return &FeedConsumer{c: c, cfg: cfg, disp: disp, logger: c.logger}, nil
}

// Cursor returns the last checkpointed position ("" before anything was loaded or handled).
func (f *FeedConsumer) Cursor() string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.cursor
}

// Run consumes the feed until ctx is canceled (then returns nil) or a non-recoverable error occurs.
func (f *FeedConsumer) Run(ctx context.Context) error { return f.consume(ctx, false) }

// CatchUp consumes the feed until it is drained, then returns nil. EventStream calls it after a realtime gap.
func (f *FeedConsumer) CatchUp(ctx context.Context) error { return f.consume(ctx, true) }

// checkpointSaveTimeout bounds one Save, which runs detached from the consumer's context so that a shutdown still
// records the last handled event.
const checkpointSaveTimeout = 15 * time.Second

func (f *FeedConsumer) consume(ctx context.Context, untilDrained bool) error {
	f.runMu.Lock()
	defer f.runMu.Unlock()
	if err := f.load(ctx); err != nil {
		if ctx.Err() != nil {
			return nil
		}
		return err
	}
	transient := 0
	for {
		if ctx.Err() != nil {
			return nil
		}
		cursor := f.Cursor()
		page, err := f.c.Events.List(ctx, cursor, f.cfg.BatchSize)
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			var expired *CursorExpiredError
			if errors.As(err, &expired) {
				if f.cfg.OnCursorExpired == nil {
					return err
				}
				f.logger.Warn("evvapartner: feed cursor expired; resynchronising", slog.String("consumerId", f.cfg.ConsumerID))
				next, cbErr := f.cfg.OnCursorExpired(context.WithoutCancel(ctx), expired)
				if cbErr != nil {
					return cbErr
				}
				if err := f.save(next); err != nil {
					return err
				}
				continue
			}
			if Retryable(err) {
				transient++
				delay := fullJitter(transient, f.cfg.PollInterval, time.Minute)
				f.logger.Warn("evvapartner: feed read failed; retrying", slog.String("error", err.Error()), slog.Duration("delay", delay))
				if sleepCtx(ctx, delay) != nil {
					return nil
				}
				continue
			}
			return err
		}
		transient = 0

		for i := range page.Events {
			if ctx.Err() != nil {
				return nil // everything handled so far is checkpointed
			}
			ev := &page.Events[i]
			if err := f.handle(ctx, ev); err != nil {
				if errors.Is(err, errStopped) {
					return nil
				}
				return err
			}
			if ev.Cursor != "" {
				if err := f.save(ev.Cursor); err != nil {
					return err
				}
			}
		}
		// The page cursor may lie past the last event shown (events filtered by grants): move there too.
		if page.NextCursor != "" && page.NextCursor != f.Cursor() {
			if err := f.save(page.NextCursor); err != nil {
				return err
			}
		}
		if !page.HasMore {
			if untilDrained {
				return nil
			}
			if sleepCtx(ctx, jittered(f.cfg.PollInterval)) != nil {
				return nil
			}
		}
	}
}

// handle runs the handler for ev with retries. It returns nil when the event is done (handled, duplicate, or skipped
// by OnPoison), errStopped on shutdown, or the terminal error.
func (f *FeedConsumer) handle(ctx context.Context, ev *Event) error {
	ev.Source = SourceFeed
	for attempt := 1; ; attempt++ {
		hctx, cancel := graceContext(ctx, f.cfg.ShutdownGrace)
		_, err := f.disp.deliver(hctx, ev)
		cancel()
		if err == nil {
			return nil
		}
		f.logger.Warn("evvapartner: event handler failed", slog.String("eventId", ev.EventID), slog.String("type", ev.Type),
			slog.Int("attempt", attempt), slog.String("error", err.Error()))
		if attempt >= f.cfg.MaxHandlerAttempts {
			if f.cfg.OnPoison != nil {
				if perr := f.cfg.OnPoison(context.WithoutCancel(ctx), ev, err); perr != nil {
					return perr
				}
				return nil
			}
			return &HandlerError{EventID: ev.EventID, Type: ev.Type, Attempts: attempt, Err: err}
		}
		if sleepCtx(ctx, fullJitter(attempt, 500*time.Millisecond, 30*time.Second)) != nil {
			return errStopped
		}
	}
}

func (f *FeedConsumer) load(ctx context.Context) error {
	f.mu.Lock()
	loaded := f.loaded
	f.mu.Unlock()
	if loaded {
		return nil
	}
	cursor, found, err := f.cfg.Checkpoints.Load(ctx, f.cfg.ConsumerID)
	if err != nil {
		return fmt.Errorf("evvapartner: loading checkpoint: %w", err)
	}
	if !found {
		cursor = f.cfg.StartAfter
	}
	f.mu.Lock()
	f.cursor, f.loaded = cursor, true
	f.mu.Unlock()
	return nil
}

func (f *FeedConsumer) save(cursor string) error {
	ctx, cancel := context.WithTimeout(context.Background(), checkpointSaveTimeout)
	defer cancel()
	if err := f.cfg.Checkpoints.Save(ctx, f.cfg.ConsumerID, cursor); err != nil {
		return fmt.Errorf("evvapartner: saving checkpoint: %w", err)
	}
	f.mu.Lock()
	f.cursor = cursor
	f.mu.Unlock()
	return nil
}

// jittered spreads d by ±20%.
func jittered(d time.Duration) time.Duration {
	if d <= 0 {
		return 0
	}
	spread := int64(d) / 5
	return d - time.Duration(spread) + time.Duration(rand.Int64N(2*spread+1))
}
