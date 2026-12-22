package evvapartner

import (
	"context"
	"encoding/json"
	"errors"
	"time"
)

// Event is the event envelope v1 (asyncapi IntegrationEvent) — identical in realtime, the durable feed and webhooks.
//
// Delivery is AT-LEAST-ONCE: the same EventID can arrive more than once (and through more than one transport).
// Deduplicate on EventID — FeedConsumer and EventStream do it for you with a DedupStore. Order is guaranteed within a
// conversation, not globally.
//
// The realtime `event` frame on the application channel carries this whole envelope as its payload (asyncapi 1.3.0:
// byte-compatible with GET /partner/v1/events); a webhook delivery's body is the same envelope.
type Event struct {
	EventID       string    `json:"eventId"`
	Type          string    `json:"type"`
	SchemaVersion int       `json:"schemaVersion"`
	OccurredAt    time.Time `json:"occurredAt"`
	PublishedAt   time.Time `json:"publishedAt"`
	ApplicationID string    `json:"applicationId"`
	AgencyID      string    `json:"agencyId"`
	// CreatorID is "" for an application's notice about itself (webhook.endpoint_unreachable: null on the wire).
	CreatorID      string `json:"creatorId"`
	ConversationID string `json:"conversationId,omitempty"`
	CorrelationID  string `json:"correlationId,omitempty"`
	// Cursor is the event's position in the durable feed: pass it back to resume. EventID — opaque, the same on the
	// feed, realtime and webhooks — is the dedupe key; there is no global sequence number, and OccurredAt is
	// informational: it never orders delivery.
	Cursor string          `json:"cursor"`
	Data   json.RawMessage `json:"data"`

	// Source says which transport delivered this copy. Not part of the wire envelope.
	Source EventSource `json:"-"`
	// Channel and Seq are set for a realtime delivery only: the channel the event arrived on and its sequence number on
	// that channel for this connection (dense, increasing; the SDK acknowledges it after the handler returned). Use
	// Cursor — present on every transport — to resume elsewhere; Seq restarts with every connection.
	Channel string `json:"-"`
	Seq     int64  `json:"-"`
}

// EventSource names the transport an event arrived through.
type EventSource string

const (
	SourceRealtime EventSource = "realtime"
	SourceFeed     EventSource = "feed"
	SourceWebhook  EventSource = "webhook"
)

// EventHandler handles one event. Return nil only once the event's effects are durable on your side: the SDK then
// acknowledges it (realtime ack, feed checkpoint, webhook 2xx). Return an error to have it delivered again.
//
// The context is NOT canceled when the consumer is asked to stop: an in-flight handler is allowed to finish (bounded
// by the consumer's ShutdownGrace), so that stopping a process does not leave half-applied work.
type EventHandler func(ctx context.Context, ev *Event) error

// DecodeData unmarshals Data into v.
func (e *Event) DecodeData(v any) error {
	if len(e.Data) == 0 {
		return errors.New("evvapartner: event has no data")
	}
	return json.Unmarshal(e.Data, v)
}

func (e *Event) validate() error {
	if e.EventID == "" {
		return errors.New("evvapartner: event without eventId")
	}
	if e.Type == "" {
		return errors.New("evvapartner: event without type")
	}
	return nil
}

// BuyerRef is data.buyerRef — this application's pairwise buyer pseudonym — or "" when the event names no buyer.
func (e *Event) BuyerRef() string {
	var d struct {
		BuyerRef *string `json:"buyerRef"`
	}
	if len(e.Data) == 0 || json.Unmarshal(e.Data, &d) != nil || d.BuyerRef == nil {
		return ""
	}
	return *d.BuyerRef
}

// ── TYPED EVENT DATA ──────────────────────────────────────────────────────────────────────────────────────────────
//
// One type per event family, field for field what the server journals. Unknown fields are ignored. TypedData picks the
// type by Event.Type.

// ConversationEventData is the data of conversation.created.
type ConversationEventData struct {
	ConversationID string    `json:"conversationId"`
	CreatedAt      time.Time `json:"createdAt"`
	BuyerRef       *string   `json:"buyerRef"`
}

// MessageEventData is the data of message.received (SenderRole USER) and message.sent. Re-read the message through
// REST: the event is content-free. Locked: the message sits behind an unlock purchase (whether — never for how much).
type MessageEventData struct {
	MessageID      string    `json:"messageId"`
	ConversationID string    `json:"conversationId"`
	SenderRole     string    `json:"senderRole"`
	Authorship     string    `json:"authorship,omitempty"`
	Locked         bool      `json:"locked"`
	CreatedAt      time.Time `json:"createdAt"`
	BuyerRef       *string   `json:"buyerRef"`
}

// ReceiptEventData is the data of message.delivered and message.read. Every creator-side message created at or before
// the watermark (DeliveredThrough / ReadThrough) has that receipt; MessageIDs lists the newest covered ones (Truncated
// when there were more).
type ReceiptEventData struct {
	ConversationID   string     `json:"conversationId"`
	MessageIDs       []string   `json:"messageIds"`
	Truncated        bool       `json:"truncated"`
	DeliveredThrough *time.Time `json:"deliveredThrough,omitempty"`
	AcknowledgedAt   *time.Time `json:"acknowledgedAt,omitempty"`
	ReadThrough      *time.Time `json:"readThrough,omitempty"`
	ReadAt           *time.Time `json:"readAt,omitempty"`
	BuyerRef         *string    `json:"buyerRef"`
}

// Receipt is the receipt word the event reports: ReceiptRead or ReceiptDelivered (the REST DTO's words).
func (d *ReceiptEventData) Receipt() string {
	if d.ReadThrough != nil || d.ReadAt != nil {
		return ReceiptRead
	}
	return ReceiptDelivered
}

// PPVEventData is the data of ppv.purchased (the message's `paid.purchased` turned true) and ppv.refunded (Full: the
// whole unlock was refunded).
type PPVEventData struct {
	MessageID      string     `json:"messageId"`
	ConversationID string     `json:"conversationId"`
	PurchasedAt    *time.Time `json:"purchasedAt,omitempty"`
	Full           *bool      `json:"full,omitempty"`
	RefundedAt     *time.Time `json:"refundedAt,omitempty"`
	BuyerRef       *string    `json:"buyerRef"`
}

// SubscriberEventData is the data of subscriber.started, subscriber.renewed and subscriber.ended (State and Reason
// are closed words on an end). BuyerRef names the subscriber even when they have no conversation with the creator.
type SubscriberEventData struct {
	ConversationID string     `json:"conversationId"`
	StartedAt      *time.Time `json:"startedAt,omitempty"`
	RenewedAt      *time.Time `json:"renewedAt,omitempty"`
	EndedAt        *time.Time `json:"endedAt,omitempty"`
	State          string     `json:"state,omitempty"`
	Reason         string     `json:"reason,omitempty"`
	BuyerRef       *string    `json:"buyerRef"`
}

// TipEventData is the data of tip.received: Target MESSAGE (a tip in a chat names its conversation and message) or POST
// (neither). No amount.
type TipEventData struct {
	OrderID        string    `json:"orderId"`
	Target         string    `json:"target"`
	ConversationID *string   `json:"conversationId"`
	MessageID      *string   `json:"messageId"`
	PaidAt         time.Time `json:"paidAt"`
	BuyerRef       *string   `json:"buyerRef"`
}

// OrderEventData is the data of the order.* events: the order, its closed subject word, and the fields of the change
// (claim, refund request, acceptance kind, …). No amount; order.paid and order.refunded need read:revenue too.
type OrderEventData struct {
	OrderID        string     `json:"orderId"`
	Subject        string     `json:"subject"`
	PaidAt         *time.Time `json:"paidAt,omitempty"`
	DeliveredAt    *time.Time `json:"deliveredAt,omitempty"`
	AcceptanceKind string     `json:"acceptanceKind,omitempty"`
	AcceptedAt     *time.Time `json:"acceptedAt,omitempty"`
	ClaimID        string     `json:"claimId,omitempty"`
	ClaimKind      string     `json:"claimKind,omitempty"`
	Reason         string     `json:"reason,omitempty"`
	SellerDueAt    *time.Time `json:"sellerDueAt,omitempty"`
	OpenedAt       *time.Time `json:"openedAt,omitempty"`
	AnsweredBy     string     `json:"answeredBy,omitempty"`
	AnsweredAt     *time.Time `json:"answeredAt,omitempty"`
	Resolution     string     `json:"resolution,omitempty"`
	ResolvedAt     *time.Time `json:"resolvedAt,omitempty"`
	RequestID      string     `json:"requestId,omitempty"`
	RequestedAt    *time.Time `json:"requestedAt,omitempty"`
	DeclinedAt     *time.Time `json:"declinedAt,omitempty"`
	Full           *bool      `json:"full,omitempty"`
	RefundedAt     *time.Time `json:"refundedAt,omitempty"`
	BuyerRef       *string    `json:"buyerRef"`
}

// MarketplaceEventData is the data of the marketplace.* events (no price, no buyer, no terms).
type MarketplaceEventData struct {
	RequestID   string     `json:"requestId,omitempty"`
	MatchID     string     `json:"matchId,omitempty"`
	ProposalID  string     `json:"proposalId,omitempty"`
	DealID      string     `json:"dealId,omitempty"`
	SubjectKind string     `json:"subjectKind,omitempty"`
	SubjectID   string     `json:"subjectId,omitempty"`
	State       string     `json:"state,omitempty"`
	Version     *int64     `json:"version,omitempty"`
	ChangedAt   *time.Time `json:"changedAt,omitempty"`
	AgreedAt    *time.Time `json:"agreedAt,omitempty"`
	BuyerRef    *string    `json:"buyerRef"`
}

// ContentEventData is the data of content.published (Via), content.retracted (Reason, a closed word),
// content.removed and content.review_decided (Decision APPROVED | REJECTED, Revision).
type ContentEventData struct {
	ContentID   string     `json:"contentId"`
	Via         string     `json:"via,omitempty"`
	PublishedAt *time.Time `json:"publishedAt,omitempty"`
	Reason      string     `json:"reason,omitempty"`
	RetractedAt *time.Time `json:"retractedAt,omitempty"`
	RemovedAt   *time.Time `json:"removedAt,omitempty"`
	Decision    string     `json:"decision,omitempty"`
	Revision    *int64     `json:"revision,omitempty"`
	DecidedAt   *time.Time `json:"decidedAt,omitempty"`
	BuyerRef    *string    `json:"buyerRef"`
}

// CommentEventData is the data of comment.created and comment.deleted on the creator's post (TargetKind CONTENT) or
// profile (CREATOR). AuthorRole is a side (CREATOR | FAN), never an account; nil on a deletion. BuyerRef names the fan
// who wrote the comment even when they have no conversation with the creator (nil for the creator's own comment).
type CommentEventData struct {
	CommentID  string     `json:"commentId"`
	TargetKind string     `json:"targetKind"`
	ContentID  *string    `json:"contentId"`
	AuthorRole *string    `json:"authorRole,omitempty"`
	CreatedAt  *time.Time `json:"createdAt,omitempty"`
	DeletedAt  *time.Time `json:"deletedAt,omitempty"`
	BuyerRef   *string    `json:"buyerRef"`
}

// MediaEventData is the data of media.quarantined, media.released and media.bytes_lost (Recoverability) of the
// creator's own asset — never a reason, a source or an operator.
type MediaEventData struct {
	MediaAssetID   string     `json:"mediaAssetId"`
	QuarantinedAt  *time.Time `json:"quarantinedAt,omitempty"`
	ReleasedAt     *time.Time `json:"releasedAt,omitempty"`
	Recoverability string     `json:"recoverability,omitempty"`
	DetectedAt     *time.Time `json:"detectedAt,omitempty"`
	BuyerRef       *string    `json:"buyerRef"`
}

// MassMessageEventData is the data of mass_message.delivered (Outcome SENT) and mass_message.failed
// (PARTIALLY_FAILED).
type MassMessageEventData struct {
	MassMessageID string    `json:"massMessageId"`
	Outcome       string    `json:"outcome"`
	CompletedAt   time.Time `json:"completedAt"`
	BuyerRef      *string   `json:"buyerRef"`
}

// LeaseEventData is the data of lease.acquired (HolderKind, ApplicationID, ExpiresAt, AcquiredAt) and lease.lost
// (FencingToken — the token that died with the lease —, Reason TAKEN_OVER | HUMAN_REPLIED | EXPIRED, LostAt).
// ConversationsService.ObserveLeaseEvent routes a lease.lost to the hold it ends.
type LeaseEventData struct {
	ConversationID string       `json:"conversationId"`
	FencingToken   FencingToken `json:"fencingToken,omitempty"`
	Reason         string       `json:"reason,omitempty"`
	LostAt         *time.Time   `json:"lostAt,omitempty"`
	HolderKind     string       `json:"holderKind,omitempty"`
	ApplicationID  *string      `json:"applicationId,omitempty"`
	ExpiresAt      *time.Time   `json:"expiresAt,omitempty"`
	AcquiredAt     *time.Time   `json:"acquiredAt,omitempty"`
	BuyerRef       *string      `json:"buyerRef"`
}

// HandoffEventData is the data of handoff.requested (To HUMAN | APPLICATION, RequestedByKind, …) and
// handoff.completed (CompletedByKind STAFF | CREATOR | APPLICATION).
type HandoffEventData struct {
	ConversationID           string     `json:"conversationId"`
	To                       string     `json:"to"`
	ApplicationID            *string    `json:"applicationId"`
	RequestedByKind          string     `json:"requestedByKind,omitempty"`
	RequestedByApplicationID *string    `json:"requestedByApplicationId,omitempty"`
	RequestedAt              *time.Time `json:"requestedAt,omitempty"`
	CompletedByKind          string     `json:"completedByKind,omitempty"`
	CompletedAt              *time.Time `json:"completedAt,omitempty"`
	BuyerRef                 *string    `json:"buyerRef"`
}

// AutomationEventData is the data of automation.resumed and of automation.paused (a reserved word: no source yet).
type AutomationEventData struct {
	ConversationID string     `json:"conversationId"`
	ResumedByKind  string     `json:"resumedByKind,omitempty"`
	ResumedAt      *time.Time `json:"resumedAt,omitempty"`
	Reason         string     `json:"reason,omitempty"`
	BuyerRef       *string    `json:"buyerRef"`
}

// AccessEventData is the data of grant.changed and access.revoked: what happened to the application's reach over one
// creator (Change: GRANT_CREATED | GRANT_REPLACED | GRANT_REVOKED | GROUP_MEMBER_ADDED | GROUP_MEMBER_REMOVED |
// GROUP_DELETED | LINK_REVOKED | LINK_ACTIVATED | LINK_UPDATED | AGENCY_SUSPENDED | AGENCY_RESTORED). access.revoked:
// no live grant reaches the creator any more (Reason = the change); grant.changed: Scopes after the change (nil when
// the change is to the link or the agency). Events are the durable record, never the access check.
type AccessEventData struct {
	CreatorID string     `json:"creatorId"`
	Change    string     `json:"change"`
	GrantID   *string    `json:"grantId"`
	GroupID   *string    `json:"groupId"`
	Scopes    []string   `json:"scopes,omitempty"`
	Reason    string     `json:"reason,omitempty"`
	ChangedAt *time.Time `json:"changedAt,omitempty"`
}

// ApprovalEventData is the data of approval.requested (Status PENDING, Reason NO_POLICY | POLICY_REQUIRES_APPROVAL |
// LIMIT_EXCEEDED) and approval.decided (Decision APPROVED | DECLINED | REVOKED; Reason only on REVOKED): the approval
// id to send back as the Partner-Approval-Id header (WithApprovalID) — never the payload, an amount or who decided.
type ApprovalEventData struct {
	ApprovalID  string     `json:"approvalId"`
	CreatorID   string     `json:"creatorId"`
	Operation   string     `json:"operation"`
	Status      string     `json:"status,omitempty"`
	Reason      string     `json:"reason,omitempty"`
	Decision    string     `json:"decision,omitempty"`
	RequestedAt *time.Time `json:"requestedAt,omitempty"`
	DecidedAt   *time.Time `json:"decidedAt,omitempty"`
	ExpiresAt   time.Time  `json:"expiresAt"`
}

// WebhookEndpointUnreachableData is the data of webhook.endpoint_unreachable: the application's own endpoint is failing
// — Stage WARNING (6 h) · CRITICAL (24 h, expired cycles moved to the DLQ) · DISABLED (72 h or the breaker's window:
// agency staff re-enable it) · RECOVERED. References, a closed stage and instants only — never the URL, a response or a
// secret. The envelope's CreatorID is "" (null): the notice is about the application itself.
type WebhookEndpointUnreachableData struct {
	EndpointID       string    `json:"endpointId"`
	Stage            string    `json:"stage"`
	FailingSince     time.Time `json:"failingSince"`
	HoursUnreachable int64     `json:"hoursUnreachable"`
	// DisablesAfterHours is nil once the endpoint is disabled, and for RECOVERED.
	DisablesAfterHours *int64 `json:"disablesAfterHours"`
}

// BuyerInterestEventData is the data of buyer.interest (read:buyer_interest): a buyer showed interest in the creator.
//
//   - Signal says what the buyer did (BuyerInterestSignalProfileViewed, …). Ignore a value you do not know: new
//     signals can be added within v1. BuyerInterestSignalCreatorSaved is reserved (nothing produces it yet).
//   - ContentID is the creator's post the interest is about — a like or save of a post, a comment on a post or a like
//     on a comment under it — and nil otherwise.
//   - BuyerRef is this application's pairwise buyer pseudonym, the same value BuyerInterestService lists, so the buyer
//     can be read (BuyerInterestService.Get) and contacted first (BuyerInterestService.OpenConversation).
//   - Sandbox is true only on an event about a synthetic sandbox creator.
//
// The envelope's ConversationID is "" and its OccurredAt and PublishedAt are rounded down to the start of the UTC hour.
// A profile view is reported at most once per buyer, creator and UTC day; taking a like or save back reports nothing;
// at most 20 buyer.interest events per buyer, creator and UTC day reach the application (the buyer-interest summary
// still counts every occurrence).
type BuyerInterestEventData struct {
	Signal    BuyerInterestSignal `json:"signal"`
	ContentID *string             `json:"contentId"`
	BuyerRef  *string             `json:"buyerRef"`
	Sandbox   bool                `json:"sandbox,omitempty"`
}

// eventDataTypes maps every event type to its typed data (a new value per call).
var eventDataTypes = map[string]func() any{
	EventConversationCreated:  func() any { return new(ConversationEventData) },
	EventMessageReceived:      func() any { return new(MessageEventData) },
	EventMessageSent:          func() any { return new(MessageEventData) },
	EventMessageDelivered:     func() any { return new(ReceiptEventData) },
	EventMessageRead:          func() any { return new(ReceiptEventData) },
	EventPPVPurchased:         func() any { return new(PPVEventData) },
	EventPPVRefunded:          func() any { return new(PPVEventData) },
	EventSubscriberStarted:    func() any { return new(SubscriberEventData) },
	EventSubscriberRenewed:    func() any { return new(SubscriberEventData) },
	EventSubscriberEnded:      func() any { return new(SubscriberEventData) },
	EventTipReceived:          func() any { return new(TipEventData) },
	EventMassMessageDelivered: func() any { return new(MassMessageEventData) },
	EventMassMessageFailed:    func() any { return new(MassMessageEventData) },
	EventAutomationPaused:     func() any { return new(AutomationEventData) },
	EventAutomationResumed:    func() any { return new(AutomationEventData) },
	EventLeaseLost:            func() any { return new(LeaseEventData) },
	EventLeaseAcquired:        func() any { return new(LeaseEventData) },
	EventHandoffRequested:     func() any { return new(HandoffEventData) },
	EventHandoffCompleted:     func() any { return new(HandoffEventData) },
	EventGrantChanged:         func() any { return new(AccessEventData) },
	EventAccessRevoked:        func() any { return new(AccessEventData) },
	EventApprovalRequested:    func() any { return new(ApprovalEventData) },
	EventApprovalDecided:      func() any { return new(ApprovalEventData) },

	EventWebhookEndpointUnreachable: func() any { return new(WebhookEndpointUnreachableData) },
	EventBuyerInterest:              func() any { return new(BuyerInterestEventData) },
}

func init() {
	for _, t := range []string{EventOrderPaid, EventOrderDelivered, EventOrderAccepted, EventOrderClaimOpened,
		EventOrderClaimAnswered, EventOrderClaimResolved, EventOrderRefundRequested, EventOrderRefundRequestDeclined,
		EventOrderRefunded} {
		eventDataTypes[t] = func() any { return new(OrderEventData) }
	}
	for _, t := range []string{EventMarketplaceRequestChanged, EventMarketplaceMatchChanged, EventMarketplaceProposalChanged,
		EventMarketplaceDealAccepted} {
		eventDataTypes[t] = func() any { return new(MarketplaceEventData) }
	}
	for _, t := range []string{EventContentPublished, EventContentRetracted, EventContentRemoved, EventContentReviewDecided} {
		eventDataTypes[t] = func() any { return new(ContentEventData) }
	}
	for _, t := range []string{EventCommentCreated, EventCommentDeleted} {
		eventDataTypes[t] = func() any { return new(CommentEventData) }
	}
	for _, t := range []string{EventMediaQuarantined, EventMediaReleased, EventMediaBytesLost} {
		eventDataTypes[t] = func() any { return new(MediaEventData) }
	}
}

// TypedData decodes Data into the typed struct of the event's type — *MessageEventData for message.received, …,
// *ApprovalEventData for approval.decided, *BuyerInterestEventData for buyer.interest — for a type switch:
//
//	switch d := data.(type) {
//	case *evvapartner.MessageEventData: …
//	case *evvapartner.ReceiptEventData: … d.Receipt() …
//	}
//
// An event type this SDK version does not know decodes into map[string]any (new types may appear within v1).
func (e *Event) TypedData() (any, error) {
	mk, ok := eventDataTypes[e.Type]
	if !ok {
		var m map[string]any
		if err := e.DecodeData(&m); err != nil {
			return nil, err
		}
		return m, nil
	}
	v := mk()
	if err := e.DecodeData(v); err != nil {
		return nil, err
	}
	return v, nil
}
