package evvapartner

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"go.evvahub.com/partner/model"
)

// ── CONVERSATION LEASES ───────────────────────────────────────────────────────
//
//
// An application holds a lease on ONE conversation while it replies. Under a live lease EVERY send and EVERY edit must
// carry the lease's CURRENT FencingToken — every application write into the conversation: a send, a paid send, an
// AI-assisted reply, each bulk item, an edit, a retraction, a reaction and a pin or unpin. A token-less write is refused even from the holder, and a holder that lost the
// lease is refused (*StaleFencingTokenError) instead of interleaving. The SDK attaches the token for you:
// HeldLease.Send, SendText, SendPaid, SendAIFanReply, Edit, Retract, React, Pin and Unpin always do, and Messages.Send,
// Messages.SendAIFanReply, PaidMessages.Send, Messages.Edit, Messages.Retract and every Bulk.SendMessages item add the
// token of the lease this client holds on that conversation
// (HoldLease) when the input names none. Once that hold is lost they refuse locally with its *LeaseLostError: the SDK
// never falls back to a token-less write.
//
// A person always wins: a takeover or a person's reply ends the lease (lease.lost), and a reply pauses automation
// (*AutomationPausedError, 5 min by default, 1–60 min per agency) — the SDK never retries into it. After a staff member
// steps in, applications are held off the conversation and edits are refused while staff holds the lease;
// IsLeaseRefusal tells all of these refusals apart from other errors. Hold as many leases at once as you serve
// conversations; there is no creator- or agency-wide lock.

// Lease TTL bounds. The server clamps too; the SDK refuses a TTL outside them before sending.
const (
	DefaultLeaseTTL = 60 * time.Second
	MinLeaseTTL     = 15 * time.Second
	MaxLeaseTTL     = 300 * time.Second
)

// LeaseHeldError: 409 LEASE_HELD — another holder leases the conversation; RetryAfter says when it ends, if known.
type LeaseHeldError struct{ *ConflictError }

// Unwrap returns the underlying *ConflictError.
func (e *LeaseHeldError) Unwrap() error { return e.ConflictError }

// StaleFencingTokenError: 409 STALE_FENCING_TOKEN — the lease this token named is gone (taken over, lapsed, a person
// replied).
type StaleFencingTokenError struct{ *ConflictError }

// Unwrap returns the underlying *ConflictError.
func (e *StaleFencingTokenError) Unwrap() error { return e.ConflictError }

// ConversationAdvancedError: 409 CONVERSATION_ADVANCED — the conditional send's ExpectedLastMessageID is no longer the
// newest message; re-read the thread before replying.
type ConversationAdvancedError struct{ *ConflictError }

// Unwrap returns the underlying *ConflictError.
func (e *ConversationAdvancedError) Unwrap() error { return e.ConflictError }

// AutomationPausedError: 409 AUTOMATION_PAUSED — a person replied (automation pauses, 5 min by default, 1–60 min per
// agency; RetryAfter = the pause's end) or was handed the conversation (no end). Never retried by the SDK.
type AutomationPausedError struct{ *ConflictError }

// Unwrap returns the underlying *ConflictError.
func (e *AutomationPausedError) Unwrap() error { return e.ConflictError }

// conflictFor types a 409 by its code.
func conflictFor(e *APIError) error {
	base := &ConflictError{e}
	switch e.Code {
	case CodeIdempotencyKeyReused, CodeIdempotencyInProgress:
		return &IdempotencyConflictError{base}
	case CodeLeaseHeld:
		return &LeaseHeldError{base}
	case CodeStaleFencingToken:
		return &StaleFencingTokenError{base}
	case CodeConversationAdvanced:
		return &ConversationAdvancedError{base}
	case CodeAutomationPaused:
		return &AutomationPausedError{base}
	}
	return base
}

// IsLeaseRefusal reports whether err is a refusal by conversation coordination: another holder or a person holds the
// conversation (*LeaseHeldError), the token is not the current lease's (*StaleFencingTokenError), a person's reply or a
// handoff to a person paused automation (*AutomationPausedError), or this client's hold is gone (*LeaseLostError). The
// SDK retries none of them: acquire the lease again, or leave the conversation to the person.
func IsLeaseRefusal(err error) bool {
	var (
		held   *LeaseHeldError
		stale  *StaleFencingTokenError
		paused *AutomationPausedError
		lost   *LeaseLostError
		api    *APIError
	)
	if errors.As(err, &api) && api.Code == CodeConversationHeld { // the AI surface's refusal of a held conversation
		return true
	}
	return errors.As(err, &held) || errors.As(err, &stale) || errors.As(err, &paused) || errors.As(err, &lost)
}

// LeaseLostError is the cause of a HoldLease context cancelled because the lease is gone: a renewal or a write under
// the hold answered 409 STALE_FENCING_TOKEN or LEASE_HELD, ObserveLeaseEvent saw its lease.lost, or it lapsed while
// renewals kept failing. Reason: STALE_FENCING_TOKEN, LEASE_HELD, TAKEN_OVER, HUMAN_REPLIED, EXPIRED, … Any other
// refusal — AUTOMATION_PAUSED in particular — keeps the hold.
type LeaseLostError struct {
	ConversationID string
	Reason         string
	Err            error
}

func (e *LeaseLostError) Error() string {
	return fmt.Sprintf("evvapartner: conversation lease lost (%s)", e.Reason)
}

// Unwrap returns the renewal error, if any.
func (e *LeaseLostError) Unwrap() error { return e.Err }

func leaseTTLSeconds(ttl time.Duration) (int, error) {
	if ttl == 0 {
		ttl = DefaultLeaseTTL
	}
	if ttl < MinLeaseTTL || ttl > MaxLeaseTTL || ttl%time.Second != 0 {
		return 0, fmt.Errorf("evvapartner: lease TTL must be whole seconds from %s to %s", MinLeaseTTL, MaxLeaseTTL)
	}
	return int(ttl / time.Second), nil
}

type leaseRequest struct {
	Action       string        `json:"action"`
	TTLSeconds   int           `json:"ttlSeconds,omitempty"`
	FencingToken *FencingToken `json:"fencingToken,omitempty"`
}

// GetLease reads who handles the conversation now: the lease, the automation pause, a pending handoff (read:messages).
func (s *ConversationsService) GetLease(ctx context.Context, creatorID, conversationID string, opts ...RequestOption) (*ConversationCoordination, error) {
	path, err := buildPath(opGetConversationLease.Path, "creatorId", creatorID, "conversationId", conversationID)
	if err != nil {
		return nil, err
	}
	var out ConversationCoordination
	if _, err := s.c.call(ctx, opGetConversationLease, path, nil, nil, &out, opts); err != nil {
		return nil, err
	}
	return &out, nil
}

// AcquireLease takes the lease for ttl (0 = DefaultLeaseTTL; 15–300 s). Attempted exactly once — a lost answer lapses
// in its TTL and a retry would meet our own lease. *LeaseHeldError (RetryAfter) while another holder has it,
// *AutomationPausedError while a person's reply pauses automation or a person was handed the conversation.
func (s *ConversationsService) AcquireLease(ctx context.Context, creatorID, conversationID string, ttl time.Duration, opts ...RequestOption) (*Lease, error) {
	seconds, err := leaseTTLSeconds(ttl)
	if err != nil {
		return nil, err
	}
	var out Lease
	err = s.lease(ctx, creatorID, conversationID, leaseRequest{Action: leaseActionAcquire, TTLSeconds: seconds}, &out,
		append(opts, WithoutIdempotencyKey()))
	if err != nil {
		return nil, err
	}
	return &out, nil
}

// RenewLease extends the lease under its current token. Idempotent by token, but openapi declares no Idempotency-Key
// for manageConversationLease, so it is attempted once (parity rule) — HoldLease simply renews again at its next tick.
// *StaleFencingTokenError once it is gone.
func (s *ConversationsService) RenewLease(ctx context.Context, creatorID, conversationID string, token FencingToken, ttl time.Duration, opts ...RequestOption) (*Lease, error) {
	seconds, err := leaseTTLSeconds(ttl)
	if err != nil {
		return nil, err
	}
	var out Lease
	if err := s.lease(ctx, creatorID, conversationID, leaseRequest{Action: leaseActionRenew, TTLSeconds: seconds, FencingToken: &token}, &out, opts); err != nil {
		return nil, err
	}
	return &out, nil
}

// ReleaseLease gives the lease back (idempotent by token; attempted once) → {conversationId, released: true}.
func (s *ConversationsService) ReleaseLease(ctx context.Context, creatorID, conversationID string, token FencingToken, opts ...RequestOption) (*LeaseReleased, error) {
	var out LeaseReleased
	if err := s.lease(ctx, creatorID, conversationID, leaseRequest{Action: leaseActionRelease, FencingToken: &token}, &out, opts); err != nil {
		return nil, err
	}
	return &out, nil
}

func (s *ConversationsService) lease(ctx context.Context, creatorID, conversationID string, body leaseRequest, out any, opts []RequestOption) error {
	path, err := buildPath(opManageConversationLease.Path, "creatorId", creatorID, "conversationId", conversationID)
	if err != nil {
		return err
	}
	_, err = s.c.call(ctx, opManageConversationLease, path, nil, body, out, opts)
	return err
}

// HandoffInput hands a conversation to a person:
type HandoffInput struct {
	// Reason is a machine code (^[a-z0-9_.:-]{1,64}$, e.g. "buyer_requested_human"); free text is refused.
	Reason string `json:"reason,omitempty"`
	// FencingToken is this application's current lease token, when it holds one (the lease is released).
	FencingToken *FencingToken `json:"fencingToken,omitempty"`
}

// Handoff hands the conversation to a person: this application's lease is released and automation stays off until a
// person hands it back. An application may not hand to an application (403 HANDOFF_NOT_PERMITTED). Attempted once.
func (s *ConversationsService) Handoff(ctx context.Context, creatorID, conversationID string, in HandoffInput, opts ...RequestOption) (*HandoffResult, error) {
	path, err := buildPath(opHandoffConversation.Path, "creatorId", creatorID, "conversationId", conversationID)
	if err != nil {
		return nil, err
	}
	var out HandoffResult
	if _, err := s.c.call(ctx, opHandoffConversation, path, nil, in, &out, append(opts, WithoutIdempotencyKey())); err != nil {
		return nil, err
	}
	return &out, nil
}

// HeldLease is the live view of a lease inside HoldLease: FencingToken is always the CURRENT (renewed) token. Write
// through it (Send, SendText, SendPaid, SendAIFanReply, Edit, Retract, React, Pin, Unpin) and the token rides along on
// every request. A write refused 409 STALE_FENCING_TOKEN or LEASE_HELD means the lease is gone: the hold is marked LOST
// (Lost, and the hold's context ends with a *LeaseLostError), every later write under it is refused locally without a
// request, and HoldLease sends no release for it.
type HeldLease struct {
	CreatorID      string
	ConversationID string

	c     *Client
	ctx   context.Context // the hold's context: its cause is a *LeaseLostError once the lease is lost
	mu    sync.Mutex
	lease Lease
	lose  context.CancelCauseFunc
	seq   uint64 // registration order: the newest live hold on a conversation supplies its token
}

// FencingToken is the current token. Every send and edit made under the lease carries it; HeldLease's own methods and
// the client's Messages / PaidMessages services attach it automatically.
func (h *HeldLease) FencingToken() FencingToken {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.lease.FencingToken
}

// Lost returns the *LeaseLostError that ended this hold, or nil while the lease lives.
func (h *HeldLease) Lost() error {
	if h.ctx == nil {
		return nil
	}
	var lost *LeaseLostError
	if errors.As(context.Cause(h.ctx), &lost) {
		return lost
	}
	return nil
}

// sendToken is the token a send or edit under this hold carries. A lost hold answers its *LeaseLostError, and a lease
// without a token is refused: nothing is ever sent token-less under a lease.
func (h *HeldLease) sendToken() (FencingToken, error) {
	if err := h.Lost(); err != nil {
		return "", err
	}
	token := h.FencingToken()
	if token == "" {
		return "", errors.New("evvapartner: the lease carries no fencing token; a send under a lease needs one")
	}
	return token, nil
}

// Send sends a message under the lease (Messages.Send) with the lease's current token, whatever in.FencingToken said.
func (h *HeldLease) Send(ctx context.Context, in SendMessageInput, opts ...RequestOption) (*Message, error) {
	token, err := h.sendToken()
	if err != nil {
		return nil, err
	}
	in.FencingToken = token
	return h.c.Messages.Send(ctx, h.CreatorID, h.ConversationID, in, opts...)
}

// SendText sends a text message under the lease with the default (AI_AUTOMATED) authorship.
func (h *HeldLease) SendText(ctx context.Context, text string, opts ...RequestOption) (*Message, error) {
	return h.Send(ctx, SendMessageInput{Body: text}, opts...)
}

// SendPaid sends a paid message under the lease (PaidMessages.Send) with the lease's current token.
func (h *HeldLease) SendPaid(ctx context.Context, in PaidMessageInput, opts ...RequestOption) (*model.PaidMessageSendResult, error) {
	token, err := h.sendToken()
	if err != nil {
		return nil, err
	}
	in.FencingToken = token
	return h.c.PaidMessages.Send(ctx, h.CreatorID, h.ConversationID, in, opts...)
}

// Edit edits a message this application sent in the conversation (Messages.Edit) with the lease's current token.
func (h *HeldLease) Edit(ctx context.Context, messageID string, in EditMessageInput, opts ...RequestOption) (*model.EditMessageResponse, error) {
	token, err := h.sendToken()
	if err != nil {
		return nil, err
	}
	in.FencingToken = token
	return h.c.Messages.Edit(ctx, h.CreatorID, h.ConversationID, messageID, in, opts...)
}

// SendAIFanReply sends an AI-assisted reply into the conversation (Messages.SendAIFanReply) with the lease's current
// token; in.ConversationRef is set to the held conversation.
func (h *HeldLease) SendAIFanReply(ctx context.Context, in model.AiFanReplySendRequest, opts ...RequestOption) (*model.AiFanReplySent, error) {
	token, err := h.sendToken()
	if err != nil {
		return nil, err
	}
	t := model.FlexString(token)
	in.ConversationRef, in.FencingToken = h.ConversationID, &t
	return h.c.Messages.SendAIFanReply(ctx, h.CreatorID, in, opts...)
}

// Retract withdraws a message this application sent in the conversation (Messages.Retract) with the lease's current
// token.
func (h *HeldLease) Retract(ctx context.Context, messageID string, opts ...RequestOption) error {
	token, err := h.sendToken()
	if err != nil {
		return err
	}
	return h.c.Messages.Retract(ctx, h.CreatorID, h.ConversationID, messageID, RetractMessageInput{FencingToken: token}, opts...)
}

// React toggles a reaction on a message of the held conversation (toggleMessageReaction) with the lease's current
// token, whatever in.FencingToken said.
func (h *HeldLease) React(ctx context.Context, messageID string, in model.ToggleMessageReactionRequest, opts ...RequestOption) (*model.ToggleMessageReactionResponse, error) {
	token, err := h.sendToken()
	if err != nil {
		return nil, err
	}
	t := model.FlexString(token)
	in.FencingToken = &t
	out, err := h.c.API.ToggleMessageReaction(ctx, h.CreatorID, h.ConversationID, messageID, in, opts...)
	h.c.leaseWriteRefused(h.CreatorID, h.ConversationID, token, err)
	return out, err
}

// Pin pins a message of the held conversation (pinMessage) with the lease's current token, whatever
// in.FencingToken said.
func (h *HeldLease) Pin(ctx context.Context, in model.PinMessageRequest, opts ...RequestOption) error {
	token, err := h.sendToken()
	if err != nil {
		return err
	}
	t := model.FlexString(token)
	in.FencingToken = &t
	err = h.c.API.PinMessage(ctx, h.CreatorID, h.ConversationID, in, opts...)
	h.c.leaseWriteRefused(h.CreatorID, h.ConversationID, token, err)
	return err
}

// Unpin removes the held conversation's pinned message (unpinMessage) with the lease's current token (the
// `fencingToken` query parameter).
func (h *HeldLease) Unpin(ctx context.Context, opts ...RequestOption) error {
	token, err := h.sendToken()
	if err != nil {
		return err
	}
	err = h.c.API.UnpinMessage(ctx, h.CreatorID, h.ConversationID, &model.UnpinMessageParams{FencingToken: string(token)}, opts...)
	h.c.leaseWriteRefused(h.CreatorID, h.ConversationID, token, err)
	return err
}

// Current is the lease as last acquired or renewed.
func (h *HeldLease) Current() Lease {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.lease
}

func (h *HeldLease) update(l *Lease) {
	h.mu.Lock()
	h.lease = *l
	h.mu.Unlock()
}

// LeaseOption configures HoldLease.
type LeaseOption func(*leaseOptions)

type leaseOptions struct {
	ttl        time.Duration
	renewEvery time.Duration
}

// WithLeaseTTL sets the lease lifetime (15–300 s; default 60 s).
func WithLeaseTTL(ttl time.Duration) LeaseOption { return func(o *leaseOptions) { o.ttl = ttl } }

// WithLeaseRenewEvery renews at this interval instead of a third of the granted lifetime.
func WithLeaseRenewEvery(d time.Duration) LeaseOption {
	return func(o *leaseOptions) { o.renewEvery = d }
}

// HoldLease acquires the lease, runs fn while the lease renews itself at a third of its lifetime, and releases it when
// fn returns (also on error or when ctx ends). fn's context is cancelled — context.Cause is a *LeaseLostError — when
// the lease is LOST: a renewal or a write under it answered 409 STALE_FENCING_TOKEN or LEASE_HELD, ObserveLeaseEvent
// saw its lease.lost, or it lapsed while renewals kept failing; a lost lease is not released (it is not ours). Any
// other refusal keeps the hold: a write answered *AutomationPausedError (RetryAfter) is returned as it is and the hold
// lives on. Acquire errors (*LeaseHeldError, *AutomationPausedError) are returned as they are: HoldLease never loops.
// While fn runs, every send and edit on the conversation through this client carries the lease's current token (see
// HeldLease).
func (s *ConversationsService) HoldLease(ctx context.Context, creatorID, conversationID string, fn func(ctx context.Context, lease *HeldLease) error, opts ...LeaseOption) error {
	var o leaseOptions
	for _, opt := range opts {
		opt(&o)
	}
	if _, err := leaseTTLSeconds(o.ttl); err != nil {
		return err
	}
	acquired, err := s.AcquireLease(ctx, creatorID, conversationID, o.ttl)
	if err != nil {
		return err
	}
	holdCtx, lose := context.WithCancelCause(ctx)
	defer lose(nil)
	held := &HeldLease{CreatorID: creatorID, ConversationID: conversationID, c: s.c, ctx: holdCtx, lease: *acquired, lose: lose}
	s.leases.add(held)
	defer s.leases.remove(held)

	done := make(chan struct{})
	renewed := make(chan struct{})
	go func() {
		defer close(renewed)
		for {
			wait := o.renewEvery
			if wait <= 0 {
				wait = time.Until(held.Current().ExpiresAt) / 3
				if wait < 500*time.Millisecond {
					wait = 500 * time.Millisecond
				}
			}
			select {
			case <-done:
				return
			case <-holdCtx.Done():
				return
			case <-time.After(wait):
			}
			next, err := s.RenewLease(holdCtx, creatorID, conversationID, held.FencingToken(), o.ttl)
			switch {
			case err == nil:
				held.update(next)
			case holdCtx.Err() != nil:
				return
			case leaseGone(err) != "":
				// Only STALE_FENCING_TOKEN and LEASE_HELD end a hold; any other refusal (AUTOMATION_PAUSED, …) is
				// retried at the next tick until the lease lapses.
				lose(&LeaseLostError{ConversationID: conversationID, Reason: leaseGone(err), Err: err})
				return
			case !time.Now().Before(held.Current().ExpiresAt):
				lose(&LeaseLostError{ConversationID: conversationID, Reason: "EXPIRED", Err: err})
				return
			}
		}
	}()

	fnErr := fn(holdCtx, held)
	close(done)
	<-renewed
	var lost *LeaseLostError
	if !errors.As(context.Cause(holdCtx), &lost) {
		// Release with a context that outlives a cancelled caller: the lease would otherwise block the next holder for
		// its whole TTL. A failed release only delays the next holder by the TTL.
		releaseCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
		_, _ = s.ReleaseLease(releaseCtx, creatorID, conversationID, held.FencingToken())
		cancel()
	}
	return fnErr
}

// ObserveLeaseEvent routes an event to the leases this client holds: a lease.lost naming a conversation (and token)
// held by HoldLease cancels that hold. Call it from your event handler (EventStream, FeedConsumer, webhooks); it reports
// whether it ended a hold.
func (s *ConversationsService) ObserveLeaseEvent(ev *Event) bool {
	if ev == nil || ev.Type != EventLeaseLost {
		return false
	}
	var data struct {
		ConversationID string        `json:"conversationId"`
		FencingToken   *FencingToken `json:"fencingToken"`
		Reason         string        `json:"reason"`
	}
	if err := ev.DecodeData(&data); err != nil || data.ConversationID == "" {
		return false
	}
	reason := data.Reason
	if reason == "" {
		reason = "LEASE_LOST"
	}
	ended := false
	for _, held := range s.leases.holds(data.ConversationID) {
		if ev.CreatorID != "" && ev.CreatorID != held.CreatorID {
			continue
		}
		if data.FencingToken != nil && *data.FencingToken != held.FencingToken() {
			continue
		}
		held.lose(&LeaseLostError{ConversationID: data.ConversationID, Reason: reason})
		ended = true
	}
	return ended
}

// leaseRegistry is every lease a client holds, by conversation id.
type leaseRegistry struct {
	mu     sync.Mutex
	byConv map[string]map[*HeldLease]struct{}
	seq    uint64
}

func (r *leaseRegistry) add(h *HeldLease) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.seq++
	h.seq = r.seq
	if r.byConv == nil {
		r.byConv = make(map[string]map[*HeldLease]struct{})
	}
	if r.byConv[h.ConversationID] == nil {
		r.byConv[h.ConversationID] = make(map[*HeldLease]struct{})
	}
	r.byConv[h.ConversationID][h] = struct{}{}
}

func (r *leaseRegistry) remove(h *HeldLease) {
	r.mu.Lock()
	defer r.mu.Unlock()
	delete(r.byConv[h.ConversationID], h)
	if len(r.byConv[h.ConversationID]) == 0 {
		delete(r.byConv, h.ConversationID)
	}
}

func (r *leaseRegistry) holds(conversationID string) []*HeldLease {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([]*HeldLease, 0, len(r.byConv[conversationID]))
	for h := range r.byConv[conversationID] {
		out = append(out, h)
	}
	return out
}

// tokenFor is the token a send or edit on this conversation carries when its input names none: the current token of
// the lease this client holds there through HoldLease, "" when it holds none. When the only hold left is lost it
// answers that hold's *LeaseLostError instead of letting the request go out token-less.
func (r *leaseRegistry) tokenFor(creatorID, conversationID string) (FencingToken, error) {
	var (
		token   FencingToken
		newest  uint64
		lostErr error
	)
	for _, h := range r.holds(conversationID) {
		if h.CreatorID != creatorID {
			continue
		}
		t, err := h.sendToken()
		if err != nil {
			lostErr = err
			continue
		}
		// Fencing tokens are OPAQUE: compared for equality only, never ordered. Two live holds on one
		// conversation (a re-acquisition inside an older hold) — the most recently acquired one supplies the token.
		if h.seq > newest {
			token, newest = t, h.seq
		}
	}
	if token == "" && lostErr != nil {
		return "", lostErr
	}
	return token, nil
}

// leaseTokenFor is tokenFor on the client's lease registry.
func (c *Client) leaseTokenFor(creatorID, conversationID string) (FencingToken, error) {
	if c == nil || c.Conversations == nil {
		return "", nil
	}
	return c.Conversations.leases.tokenFor(creatorID, conversationID)
}

// leaseWriteRefused marks LOST every hold of this client on the conversation whose current token is the one a lease
// write was sent with, when the write was refused 409 STALE_FENCING_TOKEN or LEASE_HELD: the lease is gone, so later
// writes under the hold are refused locally (*LeaseLostError) and HoldLease sends no release for it. Tokens are
// compared for equality only. Any other outcome leaves the hold as it is.
func (c *Client) leaseWriteRefused(creatorID, conversationID string, token FencingToken, err error) {
	if c == nil || c.Conversations == nil || token == "" || err == nil {
		return
	}
	code := leaseGone(err)
	if code == "" {
		return
	}
	for _, h := range c.Conversations.leases.holds(conversationID) {
		if h.CreatorID == creatorID && h.FencingToken() == token && h.lose != nil {
			h.lose(&LeaseLostError{ConversationID: conversationID, Reason: code, Err: err})
		}
	}
}

// leaseGone is the code of a refusal that means the lease is gone — 409 STALE_FENCING_TOKEN or LEASE_HELD — and "" for
// any other outcome. AUTOMATION_PAUSED in particular keeps the hold: a person's reply pauses automation for a while
// (*AutomationPausedError, RetryAfter), it does not take the lease.
func leaseGone(err error) string {
	var (
		stale *StaleFencingTokenError
		held  *LeaseHeldError
	)
	switch {
	case errors.As(err, &stale):
		return stale.Code
	case errors.As(err, &held):
		return held.Code
	}
	return ""
}
