package evvapartner

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"time"

	"go.evvahub.com/partner/model"
)

// The ERGONOMIC services: pagers, defaults (authorship), validation, uploads, leases and the events feed over the same
// operations Client.API exposes one by one.

// listEnvelope is the page shape the Partner API's lists share: {items, nextCursor, hasMore?} (the offset lists add
// total/skip/take, which the pager does not need). An absent hasMore means "more iff nextCursor" (aligned with the
// TypeScript SDK); a null nextCursor ends the listing.
type listEnvelope[T any] struct {
	Items      []T    `json:"items"`
	NextCursor string `json:"nextCursor"`
	HasMore    *bool  `json:"hasMore"`
}

func (e *listEnvelope[T]) hasMore() bool {
	if e.HasMore != nil {
		return *e.HasMore
	}
	return e.NextCursor != ""
}

// ListOptions are the common cursor-pagination options.
type ListOptions struct {
	// Limit is the page size (server default when 0). Sent as the list's own page-size parameter (`limit` or `take`).
	Limit int
	// Cursor resumes a listing from Pager.Cursor of an earlier walk.
	Cursor string
}

func (o *ListOptions) limit() int {
	if o == nil {
		return 0
	}
	return o.Limit
}

func (o *ListOptions) cursor() string {
	if o == nil {
		return ""
	}
	return o.Cursor
}

// Page-size parameter names: the specification names it per list (the events feed `limit`; the inbox, media,
// subscribers and history `take`).
const (
	pageSizeLimit = queryLimit
	pageSizeTake  = queryTake
)

func listPager[T any](c *Client, path, sizeParam string, opts *ListOptions, extra url.Values) *Pager[T] {
	return newPager(opts.cursor(), func(ctx context.Context, cursor string) (*Page[T], error) {
		q := url.Values{}
		for k, v := range extra {
			q[k] = v
		}
		if cursor != "" {
			q.Set(queryCursor, cursor)
		}
		if l := opts.limit(); l > 0 && sizeParam != "" {
			q.Set(sizeParam, strconv.Itoa(l))
		}
		var env listEnvelope[T]
		if _, err := c.do(ctx, http.MethodGet, path, q, nil, &env, nil); err != nil {
			return nil, err
		}
		return &Page[T]{Items: env.Items, NextCursor: env.NextCursor, HasMore: env.hasMore()}, nil
	})
}

// offsetPage is the {total, skip, take, items} page of the lists that page by offset only (mass messages).
type offsetPage[T any] struct {
	Total int   `json:"total"`
	Skip  int   `json:"skip"`
	Items []T   `json:"items"`
	Take  int   `json:"take"`
	More  *bool `json:"hasMore"`
}

// offsetPager walks a skip/take list; the pager's cursor is the decimal skip.
func offsetPager[T any](c *Client, path string, opts *ListOptions) *Pager[T] {
	return newPager(opts.cursor(), func(ctx context.Context, cursor string) (*Page[T], error) {
		skip := 0
		if cursor != "" {
			n, err := strconv.Atoi(cursor)
			if err != nil || n < 0 {
				return nil, fmt.Errorf("evvapartner: offset cursor %q is not a skip", cursor)
			}
			skip = n
		}
		q := url.Values{}
		if skip > 0 {
			q.Set(querySkip, strconv.Itoa(skip))
		}
		if l := opts.limit(); l > 0 {
			q.Set(pageSizeTake, strconv.Itoa(l))
		}
		var page offsetPage[T]
		if _, err := c.do(ctx, http.MethodGet, path, q, nil, &page, nil); err != nil {
			return nil, err
		}
		next := skip + len(page.Items)
		more := len(page.Items) > 0 && next < page.Total
		if page.More != nil {
			more = *page.More && len(page.Items) > 0
		}
		out := &Page[T]{Items: page.Items, HasMore: more}
		if more {
			out.NextCursor = strconv.Itoa(next)
		}
		return out, nil
	})
}

// ── APP ───────────────────────────────────────────────────────────────────────────────────────────────────────────

// AppService reads the authenticated application.
type AppService struct{ c *Client }

// Me returns the application, its agency, environment, the token's scopes and rate limits (getApplicationMe).
func (s *AppService) Me(ctx context.Context) (*Application, error) {
	var out Application
	if _, err := s.c.call(ctx, opGetApplicationMe, opGetApplicationMe.Path, nil, nil, &out, nil); err != nil {
		return nil, err
	}
	return &out, nil
}

// Capabilities returns the API version, the operations open to the application, per granted creator what it may do
// there, deprecations, how it authenticates and its limits (getApplicationCapabilities).
func (s *AppService) Capabilities(ctx context.Context) (*Capabilities, error) {
	return s.c.API.GetApplicationCapabilities(ctx)
}

// ── ACCOUNTS ──────────────────────────────────────────────────────────────────────────────────────────────────────

// AccountsService lists creators assigned to the application.
type AccountsService struct{ c *Client }

// List walks the creators the application may act for. listAccounts answers them all in one response and takes no
// paging parameters, so opts is ignored (it is kept for symmetry with the other lists).
func (s *AccountsService) List(opts *ListOptions) *Pager[Account] {
	return newPager("", func(ctx context.Context, _ string) (*Page[Account], error) {
		out, err := s.c.API.ListAccounts(ctx)
		if err != nil {
			return nil, err
		}
		return &Page[Account]{Items: out.Items}, nil
	})
}

// ── CONVERSATIONS ─────────────────────────────────────────────────────────────────────────────────────────────────

// ConversationsService reads inboxes and coordinates who replies. It also holds the client's conversation leases
// (leases.go).
type ConversationsService struct {
	c      *Client
	leases leaseRegistry
}

// ConversationListOptions filters an inbox listing (listConversations). ListOptions.Limit is the page size (`take`),
// ListOptions.Cursor a keyset cursor from an earlier page.
type ConversationListOptions struct {
	ListOptions
	// Archived is exclude (default), only or all.
	Archived string
	// Sort is recent (default), spend or unanswered.
	Sort string
	// Query filters by the counterpart's label.
	Query string
}

// List walks a creator's inbox, most recently active first (keyset cursor + take). Each row's Counterpart.BuyerRef is
// the application's pairwise buyer pseudonym.
func (s *ConversationsService) List(creatorID string, opts *ConversationListOptions) *Pager[Conversation] {
	path, err := buildPath(opListConversations.Path, "creatorId", creatorID)
	if err != nil {
		return errPager[Conversation](err)
	}
	var lo *ListOptions
	extra := url.Values{}
	if opts != nil {
		lo = &opts.ListOptions
		for name, v := range map[string]string{"archived": opts.Archived, "sort": opts.Sort, "q": opts.Query} {
			if v != "" {
				extra.Set(name, v)
			}
		}
	}
	return listPager[Conversation](s.c, path, pageSizeTake, lo, extra)
}

// Context returns what the application may know about the buyer of a conversation: the buyerRef, a label, subscriber
// state and spend tier.
func (s *ConversationsService) Context(ctx context.Context, creatorID, conversationID string) (*ConversationContext, error) {
	return s.c.API.GetBuyerContext(ctx, creatorID, conversationID)
}

// MarkRead marks the conversation read for the creator (markConversationRead, write:messages). An application's read
// moves the unread watermark only — never a buyer-visible receipt. TypeScript conversations.markRead, Python
// conversations.mark_read.
func (s *ConversationsService) MarkRead(ctx context.Context, creatorID, conversationID string, opts ...RequestOption) (*ReadState, error) {
	return s.c.API.MarkConversationRead(ctx, creatorID, conversationID, opts...)
}

// ── MESSAGES ──────────────────────────────────────────────────────────────────────────────────────────────────────

// MessagesService reads history and sends messages.
type MessagesService struct{ c *Client }

// MessageListOptions selects a window of history. Set at most one of Before and After.
type MessageListOptions struct {
	Limit int
	// Before pages backwards (older) from this cursor; empty starts at the newest message.
	Before string
}

type messagesEnvelope struct {
	Messages   []Message `json:"messages"`
	HasMore    bool      `json:"hasMore"`
	NextCursor string    `json:"nextCursor"`
}

// List pages through a conversation's messages backwards, newest first, from Before (listMessages pages with `take`).
func (s *MessagesService) List(creatorID, conversationID string, opts *MessageListOptions) *Pager[Message] {
	path, err := buildPath(opListMessages.Path, "creatorId", creatorID, "conversationId", conversationID)
	if err != nil {
		return errPager[Message](err)
	}
	var o MessageListOptions
	if opts != nil {
		o = *opts
	}
	return newPager(o.Before, func(ctx context.Context, cursor string) (*Page[Message], error) {
		q := url.Values{}
		if cursor != "" {
			q.Set(queryBefore, cursor)
		}
		if o.Limit > 0 {
			q.Set(pageSizeTake, strconv.Itoa(o.Limit))
		}
		var env messagesEnvelope
		if _, err := s.c.call(ctx, opListMessages, path, q, nil, &env, nil); err != nil {
			return nil, err
		}
		return &Page[Message]{Items: env.Messages, NextCursor: env.NextCursor, HasMore: env.HasMore}, nil
	})
}

type SendMessageInput struct {
	// Body is the text (≤ 2000 characters trimmed). May be empty when Attachments is not.
	Body string `json:"body,omitempty"`
	// Attachments are media asset ids of the creator's Vault.
	Attachments []string `json:"attachments,omitempty"`
	// Authorship declares how the message was written; "" sends AuthorshipAIAutomated (fail-safe, needs
	// write:messages:automated). AuthorshipHumanAuthored / AuthorshipAIDraftedHumanSent need write:messages:operator AND
	// OperatorRef.
	Authorship string `json:"authorship"`
	// OperatorRef is the external CRM's opaque id of the live operator who wrote or sent it (1..64 printable ASCII
	// characters): required with an operator authorship, refused with AI_AUTOMATED. Kept for the agency's audit and
	// analytics; never shown to the buyer.
	OperatorRef string `json:"operatorRef,omitempty"`
	// ReplyToMessageRef quotes a message of this conversation.
	ReplyToMessageRef string `json:"replyToMessageRef,omitempty"`
	// ViewOnce / ExpiresAt: a free message the fan may open once (CONDITIONAL: write:messages:view_once).
	ViewOnce  bool       `json:"viewOnce,omitempty"`
	ExpiresAt *time.Time `json:"expiresAt,omitempty"`
	// TemplateRef names the saved reply this message came from (counts one use).
	TemplateRef string `json:"templateRef,omitempty"`
	// ExpectedLastMessageID makes the send conditional: refused (*ConversationAdvancedError) if another message
	// arrived since this one — so a reply composed against stale context is not sent.
	ExpectedLastMessageID string `json:"expectedLastMessageId,omitempty"`
	// FencingToken sends under a conversation lease; under a live lease it is mandatory. Left empty, it is filled with
	// the current token of the lease this client holds on the conversation (HoldLease). A token that is no longer
	// current answers *StaleFencingTokenError, a person's reply *AutomationPausedError (never retried).
	FencingToken FencingToken `json:"fencingToken,omitempty"`
	// AutomationRunID is your own reference for the automation run.
	AutomationRunID string `json:"automationRunId,omitempty"`
}

var operatorRefPattern = regexp.MustCompile(`^[\x21-\x7e](?:[\x20-\x7e]*[\x21-\x7e])?$`)

// checkAuthorship mirrors the server's declaration rule: an operator authorship names its operator; an automated one
// names none. The server stays the judge of the scopes.
func checkAuthorship(authorship, operatorRef string) error {
	switch authorship {
	case AuthorshipAIAutomated, AuthorshipHumanAuthored, AuthorshipAIDraftedHumanSent:
	default:
		// The declarable set (APPLICATION_DECLARABLE): the server answers anything else 400 AUTHORSHIP_INVALID.
		return fmt.Errorf("evvapartner: an application declares authorship %s, %s or %s, not %q", AuthorshipAIAutomated,
			AuthorshipHumanAuthored, AuthorshipAIDraftedHumanSent, authorship)
	}
	switch authorship {
	case AuthorshipHumanAuthored, AuthorshipAIDraftedHumanSent:
		if operatorRef == "" {
			return fmt.Errorf("evvapartner: authorship %s needs OperatorRef (and the write:messages:operator scope)", authorship)
		}
		if len(operatorRef) > MaxOperatorRefLength || !operatorRefPattern.MatchString(operatorRef) {
			return fmt.Errorf("evvapartner: OperatorRef must be 1..%d printable ASCII characters without surrounding spaces", MaxOperatorRefLength)
		}
	default:
		if operatorRef != "" {
			return fmt.Errorf("evvapartner: OperatorRef accompanies an operator authorship only (%s or %s)", AuthorshipHumanAuthored, AuthorshipAIDraftedHumanSent)
		}
	}
	return nil
}

type messageEnvelope struct {
	Message Message `json:"message"`
}

// Send sends a message as the creator (sendMessage). It carries an Idempotency-Key (generated unless
// WithIdempotencyKey is given), so a retry — the SDK's own or yours with the same key — never sends it twice.
func (s *MessagesService) Send(ctx context.Context, creatorID, conversationID string, in SendMessageInput, opts ...RequestOption) (*Message, error) {
	path, err := buildPath(opSendMessage.Path, "creatorId", creatorID, "conversationId", conversationID)
	if err != nil {
		return nil, err
	}
	if in.Authorship == "" {
		in.Authorship = AuthorshipAIAutomated
	}
	if in.Body == "" && len(in.Attachments) == 0 {
		return nil, errors.New("evvapartner: a message needs a body or an attachment")
	}
	if err := checkAuthorship(in.Authorship, in.OperatorRef); err != nil {
		return nil, err
	}
	if in.FencingToken == "" {
		if in.FencingToken, err = s.c.leaseTokenFor(creatorID, conversationID); err != nil {
			return nil, err
		}
	}
	var out messageEnvelope
	if _, err := s.c.call(ctx, opSendMessage, path, nil, in, &out, opts); err != nil {
		s.c.leaseWriteRefused(creatorID, conversationID, in.FencingToken, err)
		return nil, err
	}
	return &out.Message, nil
}

// EditMessageInput edits the text of a message this application sent (editMessage).
type EditMessageInput struct {
	// Body is the new text: model.Value("…").
	Body model.Nullable[string] `json:"body,omitzero"`
	// ExpectedRevision is the revision you last saw; a newer one answers 409 MESSAGE_EDIT_STALE_REVISION.
	ExpectedRevision int64 `json:"expectedRevision"`
	// FencingToken edits under a conversation lease; under a live lease it is mandatory. Left empty, it is filled with
	// the current token of the lease this client holds on the conversation (HoldLease).
	FencingToken FencingToken `json:"fencingToken,omitempty"`
}

// Edit edits the text of a message this application sent (editMessage; never the creator's own). Idempotent by
// ExpectedRevision; returns the new revision.
func (s *MessagesService) Edit(ctx context.Context, creatorID, conversationID, messageID string, in EditMessageInput, opts ...RequestOption) (*model.EditMessageResponse, error) {
	path, err := buildPath(opEditMessage.Path, "creatorId", creatorID, "conversationId", conversationID, "messageId", messageID)
	if err != nil {
		return nil, err
	}
	if in.FencingToken == "" {
		if in.FencingToken, err = s.c.leaseTokenFor(creatorID, conversationID); err != nil {
			return nil, err
		}
	}
	var out model.EditMessageResponse
	if _, err := s.c.call(ctx, opEditMessage, path, nil, in, &out, opts); err != nil {
		s.c.leaseWriteRefused(creatorID, conversationID, in.FencingToken, err)
		return nil, err
	}
	return &out, nil
}

// SendAIFanReply sends an AI-assisted reply to a fan (sendAiFanReply; subject to approval, and it spends the creator's
// AI allowance). in.ConversationRef is the conversation's id; an empty in.FencingToken is filled with the current token
// of the lease this client holds on that conversation (HoldLease), and a lost hold refuses locally (*LeaseLostError).
// A held conversation answers 422 CONVERSATION_HELD (IsLeaseRefusal).
func (s *MessagesService) SendAIFanReply(ctx context.Context, creatorID string, in model.AiFanReplySendRequest, opts ...RequestOption) (*model.AiFanReplySent, error) {
	if in.FencingToken == nil || *in.FencingToken == "" {
		token, err := s.c.leaseTokenFor(creatorID, in.ConversationRef)
		if err != nil {
			return nil, err
		}
		in.FencingToken = nil
		if token != "" {
			t := model.FlexString(token)
			in.FencingToken = &t
		}
	}
	out, err := s.c.API.SendAiFanReply(ctx, creatorID, in, opts...)
	if err != nil && in.FencingToken != nil {
		s.c.leaseWriteRefused(creatorID, in.ConversationRef, FencingToken(*in.FencingToken), err)
	}
	return out, err
}

// RetractMessageInput withdraws a message this application sent (retractMessage).
type RetractMessageInput struct {
	// FencingToken retracts under a conversation lease; under a live lease it is mandatory. Left empty, it is filled with
	// the current token of the lease this client holds on the conversation (HoldLease). It travels as the
	// `fencingToken` query parameter (the operation has no body).
	FencingToken FencingToken
}

// Retract withdraws a message this application sent (retractMessage; never the creator's own). Idempotent: a message
// already withdrawn answers success too.
func (s *MessagesService) Retract(ctx context.Context, creatorID, conversationID, messageID string, in RetractMessageInput, opts ...RequestOption) error {
	path, err := buildPath(opRetractMessage.Path, "creatorId", creatorID, "conversationId", conversationID, "messageId", messageID)
	if err != nil {
		return err
	}
	if in.FencingToken == "" {
		if in.FencingToken, err = s.c.leaseTokenFor(creatorID, conversationID); err != nil {
			return err
		}
	}
	var query url.Values
	if in.FencingToken != "" {
		query = url.Values{queryFencingToken: {string(in.FencingToken)}}
	}
	_, err = s.c.call(ctx, opRetractMessage, path, query, nil, nil, opts)
	s.c.leaseWriteRefused(creatorID, conversationID, in.FencingToken, err)
	return err
}

// SendText sends a text message with the default (AI_AUTOMATED) authorship.
func (s *MessagesService) SendText(ctx context.Context, creatorID, conversationID, text string, opts ...RequestOption) (*Message, error) {
	return s.Send(ctx, creatorID, conversationID, SendMessageInput{Body: text}, opts...)
}

// SendAsOperator sends text a live operator of the application wrote. operatorRef is the CRM's opaque operator id.
func (s *MessagesService) SendAsOperator(ctx context.Context, creatorID, conversationID, operatorRef, text string, opts ...RequestOption) (*Message, error) {
	return s.Send(ctx, creatorID, conversationID, SendMessageInput{Body: text, Authorship: AuthorshipHumanAuthored, OperatorRef: operatorRef}, opts...)
}

// MessageStatusWord(st.Receipt, st.Paid) folds them into one word.
func (s *MessagesService) Status(ctx context.Context, creatorID, conversationID, messageID string) (*MessageStatus, error) {
	return s.c.API.GetMessageStatus(ctx, creatorID, conversationID, messageID)
}

// ── PAID MESSAGES (PPV) ───────────────────────────────────────────────────────────────────────────────────────────

// PaidMessagesService sends pay-per-view messages through the platform's existing money path (the buyer pays through
// the regular checkout; the application never touches money).
type PaidMessagesService struct{ c *Client }

// PaidAttachment is one file of a paid message. A FreeSample is visible without paying.
type PaidAttachment struct {
	MediaAssetID string `json:"mediaAssetId"`
	Caption      string `json:"caption,omitempty"`
	FreeSample   bool   `json:"freeSample,omitempty"`
}

type PaidMessageInput struct {
	Body        string           `json:"body,omitempty"`
	Price       Money            `json:"price"`
	Attachments []PaidAttachment `json:"attachments"`
	BlurPreview bool             `json:"blurPreview,omitempty"`
	ViewOnce    bool             `json:"viewOnce,omitempty"`
	// ExpiresAt ends the offer.
	ExpiresAt *time.Time `json:"expiresAt,omitempty"`
	// ExpectedLastMessageID / FencingToken: the conditional and leased send, as for SendMessageInput (the token is
	// mandatory under a live lease and filled from this client's HoldLease when left empty).
	ExpectedLastMessageID string       `json:"expectedLastMessageId,omitempty"`
	FencingToken          FencingToken `json:"fencingToken,omitempty"`
	// AutomationRunID is your own reference for the automation run (agency audit only).
	AutomationRunID string `json:"automationRunId,omitempty"`
}

func (in PaidMessageInput) validate() error {
	if len(in.Attachments) == 0 {
		return errors.New("evvapartner: a paid message must carry at least one attachment")
	}
	if in.Price.Minor == "" || in.Price.Currency == "" {
		return errors.New("evvapartner: a paid message needs a price (minor units and currency)")
	}
	return nil
}

type quoteEnvelope struct {
	Quote model.PaidMessageQuote `json:"quote"`
}

// Quote returns what a price means for the buyer, the platform and the creator in this conversation (quotePaidMessage,
// write:paid_messages): the Send body, answered {quote}. Informational — the ledger at unlock time is authoritative.
func (s *PaidMessagesService) Quote(ctx context.Context, creatorID, conversationID string, in PaidMessageInput) (*model.PaidMessageQuote, error) {
	if err := in.validate(); err != nil {
		return nil, err
	}
	path, err := buildPath(opQuotePaidMessage.Path, "creatorId", creatorID, "conversationId", conversationID)
	if err != nil {
		return nil, err
	}
	var out quoteEnvelope
	if _, err := s.c.call(ctx, opQuotePaidMessage, path, nil, in, &out, nil); err != nil {
		return nil, err
	}
	return &out.Quote, nil
}

// QuoteCreatorPrice is the creator-level quote (quoteCreatorPaidPrice): the Send body without a conversation.
func (s *PaidMessagesService) QuoteCreatorPrice(ctx context.Context, creatorID string, in PaidMessageInput) (*model.PaidMessageQuote, error) {
	if err := in.validate(); err != nil {
		return nil, err
	}
	path, err := buildPath(opQuoteCreatorPaidPrice.Path, "creatorId", creatorID)
	if err != nil {
		return nil, err
	}
	var out quoteEnvelope
	if _, err := s.c.call(ctx, opQuoteCreatorPaidPrice, path, nil, in, &out, nil); err != nil {
		return nil, err
	}
	return &out.Quote, nil
}

// Send sends a paid message (sendPaidMessage, write:paid_messages; CONDITIONAL). It answers the new message's ref, the
// terms it was sent with, its authorship and the quote. Without an approval policy that covers it an application's PPV
// answers 202 APPROVAL_REQUIRED; re-send with WithApprovalID once a person approved it.
func (s *PaidMessagesService) Send(ctx context.Context, creatorID, conversationID string, in PaidMessageInput, opts ...RequestOption) (*model.PaidMessageSendResult, error) {
	path, err := buildPath(opSendPaidMessage.Path, "creatorId", creatorID, "conversationId", conversationID)
	if err != nil {
		return nil, err
	}
	if err := in.validate(); err != nil {
		return nil, err
	}
	if in.FencingToken == "" {
		if in.FencingToken, err = s.c.leaseTokenFor(creatorID, conversationID); err != nil {
			return nil, err
		}
	}
	var out model.PaidMessageSendResult
	if _, err := s.c.call(ctx, opSendPaidMessage, path, nil, in, &out, opts); err != nil {
		s.c.leaseWriteRefused(creatorID, conversationID, in.FencingToken, err)
		return nil, err
	}
	return &out, nil
}

// ── MASS MESSAGES ─────────────────────────────────────────────────────────────────────────────────────────────────

// MassMessagesService drafts and sends mass messages (read:mass_messages / write:mass_messages).
type MassMessagesService struct{ c *Client }

// MassMessageInput is a mass message draft (openapi CreateMassMessageRequest). A priced one (UnlockPrice) is
// conditional for applications.
type MassMessageInput = model.CreateMassMessageRequest

// List walks a creator's mass messages (skip/take; ListOptions.Cursor is the decimal skip).
func (s *MassMessagesService) List(creatorID string, opts *ListOptions) *Pager[MassMessage] {
	path, err := buildPath(opListMassMessages.Path, "creatorId", creatorID)
	if err != nil {
		return errPager[MassMessage](err)
	}
	return offsetPager[MassMessage](s.c, path, opts)
}

// Get reads one mass message (getMassMessage).
func (s *MassMessagesService) Get(ctx context.Context, creatorID, massMessageID string) (*MassMessage, error) {
	env, err := s.c.API.GetMassMessage(ctx, creatorID, massMessageID)
	if err != nil {
		return nil, err
	}
	return &env.MassMessage, nil
}

// Create drafts a mass message; Queue sends it. The answer carries the quote of a priced one.
func (s *MassMessagesService) Create(ctx context.Context, creatorID string, in MassMessageInput, opts ...RequestOption) (*model.MassMessageWriteEnvelope, error) {
	return s.c.API.CreateMassMessage(ctx, creatorID, in, opts...)
}

// QueueMassMessageInput declares who presses send on a mass message, as SendMessageInput does for one message:
// AuthorshipAIAutomated by default (write:messages:automated), or an operator authorship with its OperatorRef
// (write:messages:operator). Recorded in the agency's audit; the fans receive the creator's broadcast.
type QueueMassMessageInput struct {
	Authorship  string
	OperatorRef string
}

// Queue starts sending a drafted mass message under the declared authorship.
func (s *MassMessagesService) Queue(ctx context.Context, creatorID, massMessageID string, in QueueMassMessageInput, opts ...RequestOption) (*MassMessage, error) {
	if in.Authorship == "" {
		in.Authorship = AuthorshipAIAutomated
	}
	if err := checkAuthorship(in.Authorship, in.OperatorRef); err != nil {
		return nil, err
	}
	body := &model.QueueMassMessageRequest{Authorship: &in.Authorship}
	if in.OperatorRef != "" {
		body.OperatorRef = &in.OperatorRef
	}
	env, err := s.c.API.QueueMassMessage(ctx, creatorID, massMessageID, body, opts...)
	if err != nil {
		return nil, err
	}
	return &env.MassMessage, nil
}

// Cancel cancels a mass message that has not finished sending.
func (s *MassMessagesService) Cancel(ctx context.Context, creatorID, massMessageID string, opts ...RequestOption) (*MassMessage, error) {
	env, err := s.c.API.CancelMassMessage(ctx, creatorID, massMessageID, opts...)
	if err != nil {
		return nil, err
	}
	return &env.MassMessage, nil
}

// ── AUTOMATIONS ───────────────────────────────────────────────────────────────────────────────────────────────────

// AutomationsService manages a creator's message automations and the ice-breaker (read:automations /
// write:automations; the ice-breaker read:ice_breaker / write:ice_breaker).
type AutomationsService struct{ c *Client }

// AutomationList is the creator's automation configuration: the supported triggers and the configured rules.
type AutomationList = model.MessageAutomationList

// AutomationInput configures one trigger (openapi UpsertMessageAutomationRequest; a priced rule is conditional).
type AutomationInput = model.UpsertMessageAutomationRequest

// List returns the supported triggers and the configured rules.
func (s *AutomationsService) List(ctx context.Context, creatorID string) (*AutomationList, error) {
	return s.c.API.ListMessageAutomations(ctx, creatorID)
}

// Get reads one trigger's rule; nil when the trigger is not configured.
func (s *AutomationsService) Get(ctx context.Context, creatorID, trigger string) (*AutomationRule, error) {
	out, err := s.c.API.GetMessageAutomation(ctx, creatorID, trigger)
	if err != nil {
		return nil, err
	}
	return out.Rule, nil
}

// declaredAuthorship fills an absent authorship with AuthorshipAIAutomated and checks the declaration like a single
// send: an application's automation and ice-breaker writes declare who composes the messages they will send.
func declaredAuthorship(authorship **string, operatorRef *string) error {
	if *authorship == nil || **authorship == "" {
		v := AuthorshipAIAutomated
		*authorship = &v
	}
	ref := ""
	if operatorRef != nil {
		ref = *operatorRef
	}
	return checkAuthorship(**authorship, ref)
}

// Put creates or updates one trigger's rule. in.Authorship defaults to AuthorshipAIAutomated; an operator authorship
// names its OperatorRef.
func (s *AutomationsService) Put(ctx context.Context, creatorID, trigger string, in AutomationInput, opts ...RequestOption) (*AutomationRule, error) {
	if err := declaredAuthorship(&in.Authorship, in.OperatorRef); err != nil {
		return nil, err
	}
	out, err := s.c.API.UpsertMessageAutomation(ctx, creatorID, trigger, in, opts...)
	if err != nil {
		return nil, err
	}
	return &out.Rule, nil
}

// Delete removes one trigger's rule.
func (s *AutomationsService) Delete(ctx context.Context, creatorID, trigger string, opts ...RequestOption) error {
	_, err := s.c.API.DeleteMessageAutomation(ctx, creatorID, trigger, opts...)
	return err
}

// History returns one trigger's rule and its recent sends (listMessageAutomationHistory — one document, not paged).
func (s *AutomationsService) History(ctx context.Context, creatorID, trigger string) (*model.MessageAutomationHistory, error) {
	return s.c.API.ListMessageAutomationHistory(ctx, creatorID, trigger)
}

// IceBreaker reads the ice-breaker configuration; nil when there is none.
func (s *AutomationsService) IceBreaker(ctx context.Context, creatorID string) (*model.IceBreakerConfig, error) {
	out, err := s.c.API.GetIceBreaker(ctx, creatorID)
	if err != nil {
		return nil, err
	}
	return out.Config, nil
}

// PutIceBreaker replaces the ice-breaker configuration and returns it as stored. in.Authorship defaults to
// AuthorshipAIAutomated; an operator authorship names its OperatorRef.
func (s *AutomationsService) PutIceBreaker(ctx context.Context, creatorID string, in model.UpsertIceBreakerRequest, opts ...RequestOption) (*model.IceBreakerConfig, error) {
	if err := declaredAuthorship(&in.Authorship, in.OperatorRef); err != nil {
		return nil, err
	}
	out, err := s.c.API.UpsertIceBreaker(ctx, creatorID, in, opts...)
	if err != nil {
		return nil, err
	}
	return out.Config, nil
}

// DeleteIceBreaker removes the ice-breaker.
func (s *AutomationsService) DeleteIceBreaker(ctx context.Context, creatorID string, opts ...RequestOption) error {
	return s.c.API.DeleteIceBreaker(ctx, creatorID, opts...)
}

// ── CONTENT AND PROFILE ───────────────────────────────────────────────────────────────────────────────────────────

// ContentService manages a creator's posts. Scheduling, comments, the storefront and the subscription plan are on
// Client.API (scheduleContent, listContentComments, getStorefront, …). TypeScript `content`, Python `content`.
type ContentService struct{ c *Client }

// List returns one page of a creator's posts (listContent: skip/take, status, scheduled, review).
func (s *ContentService) List(ctx context.Context, creatorID string, params *model.ListContentParams) (*model.ContentPage, error) {
	return s.c.API.ListContent(ctx, creatorID, params)
}

// Get reads one post.
func (s *ContentService) Get(ctx context.Context, creatorID, contentID string) (*model.ContentItem, error) {
	out, err := s.c.API.GetContent(ctx, creatorID, contentID)
	if err != nil {
		return nil, err
	}
	return &out.Item, nil
}

// Create creates a post (a draft unless Status says otherwise; a priced one is subject to the creator's price rules).
func (s *ContentService) Create(ctx context.Context, creatorID string, in model.CreateContentRequest, opts ...RequestOption) (*model.ContentCreated, error) {
	return s.c.API.CreateContent(ctx, creatorID, in, opts...)
}

// Update patches a post; a Nullable field set to model.Null clears it.
func (s *ContentService) Update(ctx context.Context, creatorID, contentID string, in model.UpdateContentRequest, opts ...RequestOption) (*model.ContentItem, error) {
	out, err := s.c.API.UpdateContent(ctx, creatorID, contentID, in, opts...)
	if err != nil {
		return nil, err
	}
	return &out.Item, nil
}

// AttachMedia attaches a Vault asset to a post (an idempotent PUT).
func (s *ContentService) AttachMedia(ctx context.Context, creatorID, contentID, mediaAssetID string, opts ...RequestOption) (*model.ContentAttachmentEnvelope, error) {
	return s.c.API.AttachContentMedia(ctx, creatorID, contentID, mediaAssetID, opts...)
}

// ProfileService reads and updates the creator's public profile (read:profile / write:profile).
type ProfileService struct{ c *Client }

// Get returns the profile.
func (s *ProfileService) Get(ctx context.Context, creatorID string) (*model.ProfileEnvelopeProfile, error) {
	out, err := s.c.API.GetAccountProfile(ctx, creatorID)
	if err != nil {
		return nil, err
	}
	return &out.Profile, nil
}

// Update patches the profile; a Nullable field set to model.Null clears it.
func (s *ProfileService) Update(ctx context.Context, creatorID string, in model.UpdateProfileRequest, opts ...RequestOption) (*model.ProfileEnvelopeProfile, error) {
	out, err := s.c.API.UpdateAccountProfile(ctx, creatorID, in, opts...)
	if err != nil {
		return nil, err
	}
	return &out.Profile, nil
}

// ── SUBSCRIBERS AND FAN LISTS ─────────────────────────────────────────────────────────────────────────────────────

// SubscribersService reads a creator's subscribers and fan lists (read:subscribers), as the TypeScript (`subscribers`)
// and Python (`subscribers`, `fan_lists`) SDKs do.
type SubscribersService struct{ c *Client }

// List walks a creator's subscribers (skip + take; ListOptions.Cursor is the decimal skip).
func (s *SubscribersService) List(creatorID string, opts *ListOptions) *Pager[model.Subscriber] {
	path, err := buildPath(opListSubscribers.Path, "creatorId", creatorID)
	if err != nil {
		return errPager[model.Subscriber](err)
	}
	return offsetPager[model.Subscriber](s.c, path, opts)
}

// FanLists returns a creator's fan lists: the built-in ones with their counts and the custom ones.
func (s *SubscribersService) FanLists(ctx context.Context, creatorID string) (*model.FanListIndex, error) {
	return s.c.API.ListFanLists(ctx, creatorID)
}

// FanList returns one page of a fan list's members (params: take, cursor).
func (s *SubscribersService) FanList(ctx context.Context, creatorID, listKey string, params *model.GetFanListParams) (*model.FanListDetail, error) {
	return s.c.API.GetFanList(ctx, creatorID, listKey, params)
}

// ── BUYER INTEREST AND FIRST CONTACT ──────────────────────────────────────────────────────────────────────────────

// BuyerInterestService reads which buyers showed interest in a creator — profile views, follows and unfollows, likes,
// saves, comments — and opens a first conversation with one of them (read:buyer_interest, never part of a creator's
// default consent; opening also needs write:messages). Each buyer is this application's pairwise buyerRef, the same
// value the buyer.interest event carries (BuyerInterestEventData). A buyer who turned off sharing their activity with
// creators is never listed.
type BuyerInterestService struct{ c *Client }

// BuyerInterestListOptions filters a buyer-interest listing (listBuyerInterest). ListOptions.Limit is the page size
// (`limit`, 1–100; the server's default is 50), ListOptions.Cursor a cursor from an earlier walk — it continues the
// window and signal it was issued for.
type BuyerInterestListOptions struct {
	ListOptions
	// Since starts the window: an RFC 3339 instant or a YYYY-MM-DD date (from the start of that UTC day), at most 30 days
	// back and not in the future. "" starts it 7 days back.
	Since string
	// Signal lists only the buyers with this signal in the window, and each summary then counts that signal alone.
	Signal BuyerInterestSignal
}

// List walks the buyers who showed interest in the creator within the window, one summary per buyer, newest interest
// first, following nextCursor until it is null. A page can be short, even empty, while more follow: the pager keeps
// reading. Pager.Cursor resumes a walk later. For a summary's Contact: see OpenConversation.
func (s *BuyerInterestService) List(creatorID string, opts *BuyerInterestListOptions) *Pager[BuyerInterestSummary] {
	params := &model.ListBuyerInterestParams{}
	if opts != nil {
		params.Since, params.Signal, params.Cursor = opts.Since, opts.Signal, opts.Cursor
		if opts.Limit > 0 {
			params.Limit = int64(opts.Limit)
		}
	}
	return s.c.API.ListBuyerInterestPager(creatorID, params)
}

// Get returns one buyer's interest in the creator (getBuyerInterest): the summary and one entry per UTC day and signal
// in the window, newest day first. params.Since starts the window like BuyerInterestListOptions.Since (nil: 7 days
// back). *NotFoundError when buyerRef does not resolve for this application and creator.
func (s *BuyerInterestService) Get(ctx context.Context, creatorID, buyerRef string, params *model.GetBuyerInterestParams) (*BuyerInterestDetail, error) {
	return s.c.API.GetBuyerInterest(ctx, creatorID, buyerRef, params)
}

// OpenConversation opens the creator's first conversation with a buyer who recently showed interest
// (openBuyerConversation; read:buyer_interest and write:messages). It sends nothing: send the first message with
// Messages.Send, which applies every rule of an ordinary send. When the creator already has a conversation with the
// buyer, that one comes back with Opened and ColdContact false, and no daily limit is used.
//
// Refusals (nothing was opened):
//
//   - 409 BUYER_NOT_CONTACTABLE, a *ConflictError: ContactRefusal(err) says why. BuyerInterestSummary.Contact gives the
//     same answer beforehand;
//   - 429 COLD_CONTACT_LIMIT_REACHED, a *RateLimitedError (IsColdContactLimit(err)): a daily first-contact limit is
//     reached; RetryAfter says when to try again;
//   - *NotFoundError: buyerRef does not resolve for this application and creator.
//
// The operation takes no Idempotency-Key, so the SDK sends it once and never retries it; calling again is safe and
// returns the same conversation.
func (s *BuyerInterestService) OpenConversation(ctx context.Context, creatorID, buyerRef string, opts ...RequestOption) (*BuyerConversationOpened, error) {
	return s.c.API.OpenBuyerConversation(ctx, creatorID, buyerRef, opts...)
}

// SimulateInterestInput is a simulated interest of a synthetic fan in a sandbox creator.
type SimulateInterestInput struct {
	// Signal is the interest to simulate (required). BuyerInterestSignalCreatorSaved, which no real act produces yet, can
	// be simulated to test your handling of it.
	Signal BuyerInterestSignal
	// ContentID names one of the creator's posts: required for content_liked and content_saved, optional for commented
	// and comment_liked (without it, the comment is on the creator's profile). An unknown post is 404 CONTENT_NOT_FOUND.
	ContentID string
	// ConversationID names an existing synthetic fan by their conversation; "" lets a new synthetic fan act.
	ConversationID string
}

// Simulate makes a synthetic fan show interest in a synthetic creator in the SANDBOX (simulateSandboxInterest; a sandbox
// application only): the same buyer.interest event the real act records, with data.sandbox true (commented also records
// comment.created), counted in the buyer-interest summary. Nothing is actually followed, liked, saved or written. The
// call carries an Idempotency-Key (generated unless WithIdempotencyKey), so a retry records nothing twice.
func (s *BuyerInterestService) Simulate(ctx context.Context, creatorID string, in SimulateInterestInput, opts ...RequestOption) (*model.SandboxSimulation, error) {
	if in.Signal == "" {
		return nil, errors.New("evvapartner: SimulateInterestInput.Signal is required")
	}
	signal := in.Signal
	body := model.SandboxSimulateRequest{Signal: &signal}
	if in.ContentID != "" {
		body.ContentID = model.Value(in.ContentID)
	}
	if in.ConversationID != "" {
		body.ConversationID = &in.ConversationID
	}
	return s.c.API.SimulateSandboxInterest(ctx, creatorID, body, opts...)
}

// ── BULK ──────────────────────────────────────────────────────────────────────────────────────────────────────────

// Each item is authorised, rate-limited, idempotent and audited like a single send; item i is sent server-side under
// BulkItemIdempotencyKey(batchKey, i). Application-only.
type BulkService struct{ c *Client }

// MaxBulkItems is the largest batch the API accepts.
const MaxBulkItems = 100

// BulkMessage is one item of a batch: exactly a sendMessage body plus its target.
type BulkMessage struct {
	CreatorID      string   `json:"creatorId"`
	ConversationID string   `json:"conversationId"`
	Body           string   `json:"body"`
	Attachments    []string `json:"attachments,omitempty"`
	// ViewOnce / ExpiresAt: as on a single send — an item that sets one may need a person's approval (that item's
	// 202 APPROVAL_REQUIRED).
	ViewOnce  bool       `json:"viewOnce,omitempty"`
	ExpiresAt *time.Time `json:"expiresAt,omitempty"`
	// Authorship declares how the item was written, as on a single send: "" sends AuthorshipAIAutomated; an operator
	// authorship (AuthorshipHumanAuthored, AuthorshipAIDraftedHumanSent) names its OperatorRef.
	Authorship  string `json:"authorship"`
	OperatorRef string `json:"operatorRef,omitempty"`
	// FencingToken sends the item under a conversation lease; under a live lease it is mandatory. Left empty, it is
	// filled with the current token of the lease this client holds on the item's conversation (HoldLease).
	FencingToken FencingToken `json:"fencingToken,omitempty"`
}

// BulkItemIdempotencyKey is the key the server sends bulk item index under: base64url(SHA-256("evva.bulk.messages.v1:"
// + batchKey + ":" + index)), unpadded. One item can be retried alone through Messages.Send with
// WithIdempotencyKey(this key).
func BulkItemIdempotencyKey(batchKey string, index int) string {
	sum := sha256.Sum256([]byte("evva.bulk.messages.v1:" + batchKey + ":" + strconv.Itoa(index)))
	return base64.RawURLEncoding.EncodeToString(sum[:])
}

// BulkItemResult is the outcome of one item, in request order. Err is nil for a sent item; the server refuses items
// one by one (a lease held by a person or another holder, a stale token, paused automation, a limit), and TypedErr
// gives that refusal its type (*LeaseHeldError, *StaleFencingTokenError, *AutomationPausedError, *RateLimitedError, …).
type BulkItemResult struct {
	Index   int
	Status  int
	Message *Message
	Err     *APIError
}

// TypedErr is Err as the typed error a single send would have returned (nil for a sent item); IsLeaseRefusal applies.
func (r BulkItemResult) TypedErr() error {
	if r.Err == nil {
		return nil
	}
	return typedError(r.Err, false)
}

// UnmarshalJSON decodes {index, status, message?, error?: {code, error, details?}}.
func (r *BulkItemResult) UnmarshalJSON(b []byte) error {
	var raw struct {
		Index   int      `json:"index"`
		Status  int      `json:"status"`
		Message *Message `json:"message"`
		Error   *struct {
			Code    string          `json:"code"`
			Error   string          `json:"error"`
			Details json.RawMessage `json:"details"`
		} `json:"error"`
	}
	if err := json.Unmarshal(b, &raw); err != nil {
		return err
	}
	*r = BulkItemResult{Index: raw.Index, Status: raw.Status, Message: raw.Message}
	if raw.Error != nil {
		r.Err = &APIError{StatusCode: raw.Status, Code: raw.Error.Code, Message: raw.Error.Error, Details: raw.Error.Details,
			Method: opBulkSendMessages.Method, Path: opBulkSendMessages.Path}
	}
	return nil
}

// SendMessages sends up to MaxBulkItems messages; results are per item (some may fail while others succeed). An item
// on a conversation this client holds a lease on carries the lease's current token; when that hold is lost the whole
// batch is refused locally (its *LeaseLostError, naming the item) and nothing is sent — the batch key covers the items
// by index, so none is dropped silently.
func (s *BulkService) SendMessages(ctx context.Context, items []BulkMessage, opts ...RequestOption) ([]BulkItemResult, error) {
	if len(items) == 0 {
		return nil, nil
	}
	if len(items) > MaxBulkItems {
		return nil, fmt.Errorf("evvapartner: at most %d items per batch, got %d", MaxBulkItems, len(items))
	}
	body := make([]BulkMessage, len(items))
	for i, it := range items {
		if it.Authorship == "" {
			it.Authorship = AuthorshipAIAutomated
		}
		if err := checkAuthorship(it.Authorship, it.OperatorRef); err != nil {
			return nil, fmt.Errorf("evvapartner: bulk item %d: %w", i, err)
		}
		if it.FencingToken == "" {
			token, err := s.c.leaseTokenFor(it.CreatorID, it.ConversationID)
			if err != nil {
				return nil, fmt.Errorf("evvapartner: bulk item %d: %w", i, err)
			}
			it.FencingToken = token
		}
		body[i] = it
	}
	var out struct {
		Items []BulkItemResult `json:"items"`
	}
	if _, err := s.c.call(ctx, opBulkSendMessages, opBulkSendMessages.Path, nil, map[string]any{"items": body}, &out, opts); err != nil {
		return nil, err
	}
	// An item refused because its lease is gone marks that hold lost, as a single send would.
	for _, r := range out.Items {
		if r.Err != nil && r.Index >= 0 && r.Index < len(body) {
			s.c.leaseWriteRefused(body[r.Index].CreatorID, body[r.Index].ConversationID, body[r.Index].FencingToken, r.TypedErr())
		}
	}
	return out.Items, nil
}

// ── EVENTS (REST) ─────────────────────────────────────────────────────────────────────────────────────────────────

// EventsService reads the durable events feed. Most applications use FeedConsumer or EventStream instead.
type EventsService struct{ c *Client }

// EventPage is one page of the durable feed: {items, nextCursor, hasMore}. An absent hasMore is read as false here:
// the feed always returns its position in nextCursor, so "more iff nextCursor" would never let a consumer rest.
type EventPage struct {
	Events []Event `json:"items"`
	// NextCursor is the cursor after the last event the application may see in this page. It can be past the last
	// event returned (events filtered by grants are skipped). Persist it only after handling the events.
	NextCursor string `json:"nextCursor"`
	HasMore    bool   `json:"hasMore"`
}

// List reads up to limit events after the cursor (from the start of retention when after is ""). A cursor older than
// retention answers *CursorExpiredError (listEvents).
func (s *EventsService) List(ctx context.Context, after string, limit int) (*EventPage, error) {
	q := url.Values{}
	if after != "" {
		q.Set(queryAfter, after)
	}
	if limit > 0 {
		q.Set(pageSizeLimit, strconv.Itoa(limit))
	}
	var out EventPage
	if _, err := s.c.call(ctx, opListEvents, opListEvents.Path, q, nil, &out, nil); err != nil {
		return nil, err
	}
	for i := range out.Events {
		out.Events[i].Source = SourceFeed
	}
	return &out, nil
}

// ServerCheckpoint is a consumer group's lease and committed position (getEventCheckpoint).
type ServerCheckpoint struct {
	Consumer string `json:"consumer"`
	// Cursor is the group's committed position ("" before the first commit).
	Cursor string `json:"cursor"`
	// FencingToken is the lease's token: commit under it, and pass it back to renew.
	FencingToken   FencingToken `json:"fencingToken"`
	LeaseExpiresAt time.Time    `json:"leaseExpiresAt"`
	Partitions     []int        `json:"partitions"`
}

// CheckpointOptions select the partitions wanted and, to renew, the lease's fencing token.
type CheckpointOptions struct {
	Partitions   []int
	FencingToken FencingToken
}

// GetCheckpoint acquires, takes over or renews a consumer group's partition lease: it answers the group's committed
// cursor and the lease's fencing token. 409 LEASE_HELD (*LeaseHeldError, with RetryAfter) while another member holds
// a requested partition. TypeScript events.getCheckpoint, Python events.get_checkpoint.
func (s *EventsService) GetCheckpoint(ctx context.Context, consumer string, opts *CheckpointOptions) (*ServerCheckpoint, error) {
	if consumer == "" {
		return nil, errors.New("evvapartner: consumer is required")
	}
	q := url.Values{queryConsumer: {consumer}}
	if opts != nil {
		if len(opts.Partitions) > 0 {
			parts := make([]string, len(opts.Partitions))
			for i, p := range opts.Partitions {
				parts[i] = strconv.Itoa(p)
			}
			q.Set(queryPartitions, strings.Join(parts, ","))
		}
		if opts.FencingToken != "" {
			q.Set(queryFencingToken, string(opts.FencingToken))
		}
	}
	var out ServerCheckpoint
	if _, err := s.c.call(ctx, opGetEventCheckpoint, opGetEventCheckpoint.Path, q, nil, &out, nil); err != nil {
		return nil, err
	}
	return &out, nil
}

// CommitCheckpoint commits a consumer group's position under the lease's fencing token. 409 STALE_FENCING_TOKEN /
// NOT_LEASED when another member took the lease over.
func (s *EventsService) CommitCheckpoint(ctx context.Context, consumer, cursor string, token FencingToken, opts ...RequestOption) error {
	if consumer == "" || cursor == "" || token == "" {
		return errors.New("evvapartner: consumer, cursor and fencing token are required")
	}
	body := map[string]string{"consumer": consumer, "cursor": cursor, "fencingToken": string(token)}
	_, err := s.c.call(ctx, opCommitEventCheckpoint, opCommitEventCheckpoint.Path, nil, body, nil, opts)
	return err
}
