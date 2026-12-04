package evvapartner

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"
)

// EventStreamConfig configures an EventStream: realtime for latency, the durable feed for completeness.
type EventStreamConfig struct {
	// ConsumerID names the feed checkpoint. Required.
	ConsumerID string
	// Checkpoints persists the feed position. Required.
	Checkpoints CheckpointStore
	// Dedup is shared by the realtime and feed paths. Default: a NON-durable MemoryDedupStore — use a durable one
	// (FileDedupStore or your database) so that a restart does not re-handle recent events.
	Dedup DedupStore
	// DedupTTL defaults to DefaultDedupTTL.
	DedupTTL time.Duration
	// Handler handles each event once (per DedupStore), whichever path delivered it.
	Handler EventHandler

	// Realtime tunes the realtime connection. Its Handler, Dedup and OnGap must be left empty: the stream sets them.
	Realtime RealtimeConfig
	// DisableRealtime polls the feed only.
	DisableRealtime bool
	// ReconcileInterval runs a feed catch-up this often even when realtime reported no gap; it also advances the
	// durable checkpoint. Default 60s.
	ReconcileInterval time.Duration

	// Feed tuning; see FeedConfig.
	BatchSize          int
	PollInterval       time.Duration
	StartAfter         string
	MaxHandlerAttempts int
	OnPoison           func(ctx context.Context, ev *Event, err error) error
	OnCursorExpired    func(ctx context.Context, expired *CursorExpiredError) (resetTo string, err error)
	ShutdownGrace      time.Duration
}

// EventStream receives events with low latency over realtime and guarantees at-least-once delivery through the
// durable feed:
//
//   - at start, and whenever the realtime path reports a gap (refused resume, RESUME_REJECTED, a skipped sequence, a
//     failed handler, …), the feed is caught up from the last checkpoint;
//   - while a catch-up runs, realtime deliveries wait, so events are handled in feed order; the realtime copies of
//     events the feed already handled are skipped by the shared DedupStore and acknowledged;
//   - a periodic catch-up (ReconcileInterval) advances the durable checkpoint and picks up anything missed silently;
//   - if realtime cannot be used at all (e.g. its channel is denied), the stream keeps going on the feed alone,
//     polling every PollInterval;
//   - canceling the context stops both paths gracefully; Run returns nil.
type EventStream struct {
	c      *Client
	cfg    EventStreamConfig
	feed   *FeedConsumer
	rt     *RealtimeClient
	gate   *catchUpGate
	wake   chan struct{}
	rtDown atomic.Bool
	rtErr  atomic.Value // error
}

// NewEventStream validates cfg and builds a stream.
func (c *Client) NewEventStream(cfg EventStreamConfig) (*EventStream, error) {
	if cfg.Handler == nil {
		return nil, errors.New("evvapartner: EventStreamConfig.Handler is required")
	}
	if cfg.Realtime.Handler != nil || cfg.Realtime.Dedup != nil || cfg.Realtime.OnGap != nil {
		return nil, errors.New("evvapartner: EventStreamConfig.Realtime.Handler, Dedup and OnGap are set by the stream; leave them empty")
	}
	if cfg.ReconcileInterval <= 0 {
		cfg.ReconcileInterval = 60 * time.Second
	}
	if cfg.PollInterval <= 0 {
		cfg.PollInterval = 2 * time.Second
	}
	s := &EventStream{c: c, cfg: cfg, gate: newCatchUpGate(), wake: make(chan struct{}, 1)}
	disp := newDispatcher(cfg.Handler, cfg.Dedup, cfg.DedupTTL, c.logger)

	feed, err := c.NewFeedConsumer(FeedConfig{
		ConsumerID:         cfg.ConsumerID,
		Checkpoints:        cfg.Checkpoints,
		BatchSize:          cfg.BatchSize,
		PollInterval:       cfg.PollInterval,
		StartAfter:         cfg.StartAfter,
		MaxHandlerAttempts: cfg.MaxHandlerAttempts,
		OnPoison:           cfg.OnPoison,
		OnCursorExpired:    cfg.OnCursorExpired,
		ShutdownGrace:      cfg.ShutdownGrace,
		dispatcher:         disp,
	})
	if err != nil {
		return nil, err
	}
	s.feed = feed

	if !cfg.DisableRealtime {
		rc := cfg.Realtime
		rc.dispatcher = disp
		rc.gate = s.gate
		rc.ShutdownGrace = firstPositive(rc.ShutdownGrace, cfg.ShutdownGrace)
		rc.OnGap = func(_ context.Context, g Gap) {
			// Hold realtime deliveries from now on, and have the feed fill the gap.
			s.gate.request()
			s.poke()
		}
		rt, err := c.NewRealtimeClient(rc)
		if err != nil {
			return nil, err
		}
		s.rt = rt
	}
	return s, nil
}

func firstPositive(values ...time.Duration) time.Duration {
	for _, v := range values {
		if v > 0 {
			return v
		}
	}
	return 0
}

func (s *EventStream) poke() {
	select {
	case s.wake <- struct{}{}:
	default:
	}
}

// RealtimeErr returns the error that stopped the realtime path, if it stopped (the stream then continues on the feed).
func (s *EventStream) RealtimeErr() error {
	if v, ok := s.rtErr.Load().(error); ok {
		return v
	}
	return nil
}

// Cursor returns the durable feed checkpoint.
func (s *EventStream) Cursor() string { return s.feed.Cursor() }

// Run runs until ctx is canceled (returning nil) or the feed path fails for good (returning its error).
func (s *EventStream) Run(ctx context.Context) error {
	if s.rt == nil {
		return s.feed.Run(ctx)
	}
	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	// The first catch-up runs before any realtime event is handled.
	s.gate.request()
	s.poke()

	var wg sync.WaitGroup
	var feedErr error
	wg.Add(2)
	go func() {
		defer wg.Done()
		if err := s.rt.Run(runCtx); err != nil && runCtx.Err() == nil {
			s.rtErr.Store(err)
			s.rtDown.Store(true)
			s.c.logger.Warn("evvapartner: realtime stopped; continuing on the durable feed alone", slog.String("error", err.Error()))
			s.poke()
		}
	}()
	go func() {
		defer wg.Done()
		feedErr = s.reconcile(runCtx)
		if feedErr != nil {
			cancel()
		}
		// Never leave the realtime path parked on a closed gate after the feed path has ended.
		s.gate.release()
	}()
	wg.Wait()
	return feedErr
}

// reconcile runs feed catch-ups when poked by a gap, on the reconcile interval, or — with realtime down — on the
// poll interval.
func (s *EventStream) reconcile(ctx context.Context) error {
	timer := time.NewTimer(s.cfg.ReconcileInterval)
	defer timer.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-s.wake:
		case <-timer.C:
			s.gate.request()
		}
		for {
			gen := s.gate.begin()
			if err := s.feed.CatchUp(ctx); err != nil {
				return err
			}
			if ctx.Err() != nil {
				return nil
			}
			if s.gate.finish(gen) {
				break
			}
		}
		next := s.cfg.ReconcileInterval
		if s.rtDown.Load() {
			next = jittered(s.cfg.PollInterval)
		}
		if !timer.Stop() {
			select {
			case <-timer.C:
			default:
			}
		}
		timer.Reset(next)
	}
}
