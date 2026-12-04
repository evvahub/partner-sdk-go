package evvapartner

import (
	"context"
	"errors"
	"fmt"
	"math"
	"math/rand/v2"
	"net/http"
	"time"

	"go.evvahub.com/partner/model"
)

// ── POLLING WITH BACKOFF ───────────────────────────────────────────────────────────────────────────
//
// The durable feed, realtime and webhooks are the PREFERRED signal; WaitFor is the fallback for a status that has no
// event.
//
// Wait i (1-based) is full jitter random · min(MaxDelay, InitialDelay · Factor^(i−1)), never under MinDelay (no tight
// loop) and never past MaxWait in total (ErrPollTimeout). A 429 or 503 the HTTP client gave up on is not fatal: the poll
// waits at least its Retry-After and asks again; every other error ends the poll. Cancelled with ctx. The same
// contract in all four SDKs (TypeScript waitFor, Python wait_for / async_wait_for, PHP).
//
// The typed wrappers below are WaitFor over the generated reads, each with the terminal states of its server
// vocabulary. Every one returns the last value read when it times out, together with an error wrapping ErrPollTimeout.

// PollOptions tunes WaitFor; zero fields take the defaults below.
type PollOptions struct {
	InitialDelay time.Duration // default 1 s
	Factor       float64       // default 2
	MaxDelay     time.Duration // the interval ceiling, default 30 s
	MinDelay     time.Duration // the floor of every wait, default 500 ms
	MaxWait      time.Duration // the total ceiling, default 10 min

	random func() float64
	sleep  func(ctx context.Context, d time.Duration) error
	now    func() time.Time
}

// ErrPollTimeout: the status did not become terminal within MaxWait. The error returned wraps it.
var ErrPollTimeout = errors.New("evvapartner: the status did not become terminal in time")

func (o PollOptions) withDefaults() PollOptions {
	if o.InitialDelay <= 0 {
		o.InitialDelay = time.Second
	}
	if o.Factor <= 0 {
		o.Factor = 2
	}
	if o.MaxDelay <= 0 {
		o.MaxDelay = 30 * time.Second
	}
	if o.MinDelay <= 0 {
		o.MinDelay = 500 * time.Millisecond
	}
	if o.MinDelay > o.MaxDelay {
		o.MinDelay = o.MaxDelay
	}
	if o.MaxWait <= 0 {
		o.MaxWait = 10 * time.Minute
	}
	if o.random == nil {
		o.random = rand.Float64
	}
	if o.sleep == nil {
		o.sleep = sleepCtx
	}
	if o.now == nil {
		o.now = time.Now
	}
	return o
}

// pollDelay is the wait before poll attempt+1, floored at retryAfter when the server sent one.
func (o PollOptions) pollDelay(attempt int, retryAfter time.Duration) time.Duration {
	ceiling := math.Min(float64(o.MaxDelay), float64(o.InitialDelay)*math.Pow(o.Factor, float64(attempt-1)))
	d := time.Duration(o.random() * ceiling)
	if d < o.MinDelay {
		d = o.MinDelay
	}
	if retryAfter > d {
		d = retryAfter
	}
	return d
}

// WaitFor polls fetch until until(value) holds and returns that value. It returns an error wrapping ErrPollTimeout
// (with the last value) past MaxWait, ctx's error when ctx ends, and any error of fetch other than a 429/503.
func WaitFor[T any](ctx context.Context, fetch func(ctx context.Context) (T, error), until func(T) bool, opts PollOptions) (T, error) {
	o := opts.withDefaults()
	started := o.now()
	var last T
	for attempt := 1; ; attempt++ {
		if err := ctx.Err(); err != nil {
			return last, err
		}
		var retryAfter time.Duration
		value, err := fetch(ctx)
		if err == nil {
			last = value
			if until(value) {
				return value, nil
			}
		} else {
			var api *APIError
			if !errors.As(err, &api) || (api.StatusCode != http.StatusTooManyRequests && api.StatusCode != http.StatusServiceUnavailable) {
				return last, err
			}
			retryAfter = api.RetryAfter
		}
		delay := o.pollDelay(attempt, retryAfter)
		waited := o.now().Sub(started)
		if waited+delay > o.MaxWait {
			return last, fmt.Errorf("%w (waited %s)", ErrPollTimeout, waited.Round(time.Millisecond))
		}
		if err := o.sleep(ctx, delay); err != nil {
			return last, err
		}
	}
}

// ── TYPED POLLING WRAPPERS ─────────────────────────────────────────────────────────────────────────────

// mediaSettled: the asset left uploaded/processing (ready, failed or quarantined — model.MediaStatus).
func mediaSettled(status model.MediaStatus) bool {
	return status != model.MediaStatusUploaded && status != model.MediaStatusProcessing
}

// aiJobSettled: REQUESTED, QUEUED, PLANNED, RUNNING are not. An unknown future word counts as terminal only when it is
// not one of the known in-flight words (a poll must never spin on a state it cannot read).
func aiJobSettled(state string) bool {
	switch state {
	case "REQUESTED", "QUEUED", "PLANNED", "RUNNING", "PENDING", "":
		return false
	}
	return true
}

// WaitForMediaAsset polls getMediaAsset until the asset's processing settled — Status ready, failed or quarantined —
// and returns the asset. Prefer the media.* events where they exist; media ready/failed has no event source, so this
// poll is the way to know.
func (s *MediaService) WaitForMediaAsset(ctx context.Context, creatorID, mediaAssetID string, opts PollOptions) (*model.MediaAssetDetail, error) {
	return WaitFor(ctx, func(ctx context.Context) (*model.MediaAssetDetail, error) {
		return s.c.API.GetMediaAsset(ctx, creatorID, mediaAssetID)
	}, func(a *model.MediaAssetDetail) bool { return a != nil && mediaSettled(a.Status) }, opts)
}

// WaitForAiStudioImage polls getAiStudioImage until the generation settled (SUCCEEDED, FAILED, CANCELLED or REFUSED).
// AI jobs have no completion event (MODULE ai writes none), so this is the signal.
func (a *API) WaitForAiStudioImage(ctx context.Context, creatorID, generationRef string, opts PollOptions) (*model.AiStudioImage, error) {
	env, err := WaitFor(ctx, func(ctx context.Context) (*model.AiGenerationEnvelope, error) {
		return a.GetAiStudioImage(ctx, creatorID, generationRef)
	}, func(e *model.AiGenerationEnvelope) bool { return e != nil && aiJobSettled(e.Generation.State) }, opts)
	if env == nil {
		return nil, err
	}
	return &env.Generation, err
}

// WaitForAiWorkflowRun polls getAiWorkflowRun until the run settled and returns the run object (its `state` is
// SUCCEEDED, FAILED, CANCELLED or REFUSED).
func (a *API) WaitForAiWorkflowRun(ctx context.Context, creatorID, runRef string, opts PollOptions) (model.AiOpaqueObject, error) {
	env, err := WaitFor(ctx, func(ctx context.Context) (*model.AiWorkflowRunEnvelope, error) {
		return a.GetAiWorkflowRun(ctx, creatorID, runRef)
	}, func(e *model.AiWorkflowRunEnvelope) bool { return e != nil && aiJobSettled(stateOf(e.Run)) }, opts)
	if env == nil {
		return nil, err
	}
	return env.Run, err
}

// WaitForAiAutomationRun polls getAiAutomationRun until the run settled ({run: {state}} SUCCEEDED, FAILED or
// CANCELLED) and returns the whole answer (run, counts, targets).
func (a *API) WaitForAiAutomationRun(ctx context.Context, creatorID, runRef string, opts PollOptions) (model.AiOpaqueObject, error) {
	return WaitFor(ctx, func(ctx context.Context) (model.AiOpaqueObject, error) {
		return a.GetAiAutomationRun(ctx, creatorID, runRef)
	}, func(o model.AiOpaqueObject) bool {
		run, _ := o["run"].(map[string]any)
		return run != nil && aiJobSettled(stateOf(run))
	}, opts)
}

// WaitForAiFanReplySuggestion polls getAiFanReplySuggestion until the suggestion is READY (Text set) or FAILED.
func (a *API) WaitForAiFanReplySuggestion(ctx context.Context, creatorID, suggestionRef string, opts PollOptions) (*model.AiFanReplySuggestionSuggestion, error) {
	out, err := WaitFor(ctx, func(ctx context.Context) (*model.AiFanReplySuggestion, error) {
		return a.GetAiFanReplySuggestion(ctx, creatorID, suggestionRef)
	}, func(s *model.AiFanReplySuggestion) bool { return s != nil && aiJobSettled(s.Suggestion.State) }, opts)
	if out == nil {
		return nil, err
	}
	return &out.Suggestion, err
}

// WaitForPublished polls getContent until a scheduled post is no longer waiting: PUBLISHED (or ARCHIVED), or a DRAFT
// whose schedule was removed or whose publication is blocked (PublishBlockedReason). The content.published event says
// it too (preferred); scheduling itself has no event, hence this poll.
func (s *ContentService) WaitForPublished(ctx context.Context, creatorID, contentID string, opts PollOptions) (*model.ContentItem, error) {
	env, err := WaitFor(ctx, func(ctx context.Context) (*model.ContentItemEnvelope, error) {
		return s.c.API.GetContent(ctx, creatorID, contentID)
	}, func(e *model.ContentItemEnvelope) bool {
		if e == nil {
			return false
		}
		it := e.Item
		return it.Status != model.ContentStatusDraft || it.ScheduledAt == nil || it.PublishBlockedReason != nil
	}, opts)
	if env == nil {
		return nil, err
	}
	return &env.Item, err
}

func stateOf(m map[string]any) string {
	s, _ := m["state"].(string)
	return s
}
