package evvapartner

import (
	"fmt"
	"net/url"
	"sort"
	"strings"
)

// ── THE WIRE CONTRACT, IN ONE PLACE ───────────────────────────────────────────────────────────────────────────────
//
// Every endpoint path, query parameter, header, body field vocabulary and realtime constant the SDK uses is declared
// in this file and in the files generated from the Partner API OpenAPI document (contract_gen.go — the operation
// table; api_gen.go — one typed method per operation; model/model_gen.go — the typed shapes), and nowhere else.
// Operation status, for an APPLICATION token:
//
//	SERVED    the operation is open to integration applications.
//	PROPOSED  planned for applications, not callable with an application token yet.

// Paths: every operation's method and `{name}` path template is its op<OperationId> entry in contract_gen.go;
// buildPath fills and path-escapes the placeholders. Only the realtime endpoint is declared here.
const (
	// Realtime endpoint path on the API host: wss://api.<domain>/realtime. SERVED.
	realtimePath = "/realtime"
)

// Query parameter names the ergonomic services set by hand — openapi's own names (every other query string is encoded
// by the generated model.<Op>Params types).
const (
	queryCursor       = "cursor"       // the inbox keyset cursor
	queryLimit        = "limit"        // page size of the events feed
	queryTake         = "take"         // page size of the inbox, messages and the skip/take lists
	querySkip         = "skip"         // offset of the skip/take lists (media, subscribers, mass messages)
	queryBefore       = "before"       // message history, backwards
	queryAfter        = "after"        // the events feed cursor
	queryConsumer     = "consumer"     // GET /events/checkpoints?consumer=
	queryPartitions   = "partitions"   // comma-separated partition numbers 0..15
	queryFencingToken = "fencingToken" // renew the consumer-group lease this token holds
)

// Headers.
const (
	headerAuthorization  = "Authorization"
	headerRequestID      = "X-Request-Id" // SERVED: honoured when it matches the kernel's request-id charset
	headerIdempotencyKey = "Idempotency-Key"
	// headerApprovalID re-sends a call a person approved: a conditional operation answers 202 {code: APPROVAL_REQUIRED,
	// approvalId, status, reason, expiresAt}; the same request re-sent with this header executes once (a consumed approval
	// never re-authorises). The 202 is idempotent by Idempotency-Key: pass the same WithIdempotencyKey on the first call
	// and the re-send to get the same request back rather than a second one.
	headerApprovalID      = "Partner-Approval-Id"
	headerRetryAfter      = "Retry-After"
	headerUserAgent       = "User-Agent"
	headerWWWAuthenticate = "WWW-Authenticate"
	headerDeprecation     = "Deprecation" // RFC 9745, read-only (warned once per operation)
	headerSunset          = "Sunset"      // RFC 8594, read-only
	headerAPIVersion      = "API-Version"
)

// OAuth 2.0 vocabulary (RFC 6749, RFC 7521/7523).
const (
	grantTypeClientCredentials = "client_credentials"
	clientAssertionTypeJWT     = "urn:ietf:params:oauth:client-assertion-type:jwt-bearer"
	// MaxAssertionTTL is the longest lifetime the API accepts for a private_key_jwt assertion.
	MaxAssertionTTL = 5 * 60 // seconds
)

// Error codes the SDK branches on. Every other code is surfaced verbatim in APIError.Code.
const (
	CodeIdempotencyKeyReused  = "IDEMPOTENCY_KEY_REUSED"
	CodeIdempotencyInProgress = "IDEMPOTENCY_IN_PROGRESS"
	CodeCursorExpired         = "CURSOR_EXPIRED"
	CodeWebhooksMoved         = "WEBHOOKS_MOVED"
	CodeApprovalRequired      = "APPROVAL_REQUIRED"     // 202: a human must approve
	CodeLeaseHeld             = "LEASE_HELD"            // another holder; Retry-After when its end is known
	CodeStaleFencingToken     = "STALE_FENCING_TOKEN"   // the lease this token named is gone
	CodeConversationAdvanced  = "CONVERSATION_ADVANCED" // conditional send: a newer message exists
	CodeAutomationPaused      = "AUTOMATION_PAUSED"     // a person replied (5 min default, 1–60) or was handed it
	CodeHandoffNotPermitted   = "HANDOFF_NOT_PERMITTED" // 403: an application hands to a person only
	CodeConversationHeld      = "CONVERSATION_HELD"     // 422 on the AI surface: a person or another holder has the conversation
	// Approval-gated operations.
	CodeApprovalConsumed       = "APPROVAL_CONSUMED"        // 409: the approval was used by another request
	CodeApprovalMismatch       = "APPROVAL_MISMATCH"        // 403: the request is not the one that was approved
	CodeIdempotencyKeyRequired = "IDEMPOTENCY_KEY_REQUIRED" // 400: an approval-gated, AI or bulk write without a key
	CodeQueuedPriceLocked      = "QUEUED_PRICE_LOCKED"      // 409: a queued paid broadcast's price can no longer change
	// Buyer interest and first contact (read:buyer_interest).
	CodeBuyerNotContactable     = "BUYER_NOT_CONTACTABLE"      // 409: a first conversation is refused; details.reason says why
	CodeColdContactLimitReached = "COLD_CONTACT_LIMIT_REACHED" // 429: a daily first-contact limit; nothing was opened
	CodeContentNotFound         = "CONTENT_NOT_FOUND"          // 404: contentId is not one of the creator's posts
	codeOAuthInvalidToken       = "invalid_token"
)

// OAuth 2.0 errors of the token endpoint and of token revocation (RFC 6749 section 5.2): AuthError.Code. The 400s and
// the 401 invalid_client are never retried with the same credentials; temporarily_unavailable is a 503 with
// Retry-After (a *ServerError, retried like any token request).
const (
	OAuthErrInvalidRequest         = "invalid_request"
	OAuthErrInvalidClient          = "invalid_client"
	OAuthErrUnauthorizedClient     = "unauthorized_client"
	OAuthErrUnsupportedGrantType   = "unsupported_grant_type"
	OAuthErrInvalidScope           = "invalid_scope"
	OAuthErrTemporarilyUnavailable = "temporarily_unavailable"
)

// Authorship values. The server decides WHO sent a message (source); an
// application DECLARES how it was written, and the server accepts only what the creator's consent covers:
//
//	AI_AUTOMATED                          ⇐ write:messages:automated (no operatorRef)
//	HUMAN_AUTHORED, AI_DRAFTED_HUMAN_SENT ⇐ write:messages:operator + operatorRef (the external CRM's operator id)
//
// A missing or unpermitted declaration is a closed 400/403, never a silent default.
const (
	// AuthorshipAIAutomated is the SDK's default for every send: fail-safe (write:messages:automated).
	AuthorshipAIAutomated = "AI_AUTOMATED"
	// AuthorshipHumanAuthored: a live operator of the application wrote it (write:messages:operator + OperatorRef).
	AuthorshipHumanAuthored = "HUMAN_AUTHORED"
	// AuthorshipAIDraftedHumanSent: an AI draft an operator reviewed and sent (write:messages:operator + OperatorRef).
	AuthorshipAIDraftedHumanSent = "AI_DRAFTED_HUMAN_SENT"
	// AuthorshipAIGeneratedApproved is in the platform's vocabulary but NOT declarable by an application (400
	// AUTHORSHIP_INVALID); kept for reading messages.
	AuthorshipAIGeneratedApproved = "AI_GENERATED_APPROVED"
)

// OperatorAuthorshipScope is the scope an operator-authored declaration needs (never in a default consent).
const OperatorAuthorshipScope = "write:messages:operator"

// BuyerInterestScope is the scope of buyer interest: the buyer.interest event, the buyer-interest reads and — with
// write:messages — opening a first conversation with an interested buyer (BuyerInterestService). Never part of a
// creator's default consent.
const BuyerInterestScope = "read:buyer_interest"

// MaxOperatorRefLength bounds OperatorRef: an opaque id of 1..64 printable ASCII characters, no surrounding spaces.
const MaxOperatorRefLength = 64

// Lease actions — the body of POST …/conversations/:id/lease.
const (
	leaseActionAcquire = "acquire"
	leaseActionRenew   = "renew"
	leaseActionRelease = "release"
)

// Event types of the v1 event envelope — the same in the durable feed, the realtime application channel and webhooks.
// Typed data for each type: events.go. The SDK knows every type, so a newly produced one needs no SDK change.
// The five money events (ppv.purchased, ppv.refunded, tip.received, order.paid, order.refunded) reach only a token
// that holds both the domain scope and read:revenue, on every channel.
const (
	EventConversationCreated        = "conversation.created"
	EventMessageReceived            = "message.received"
	EventMessageSent                = "message.sent"
	EventMessageRead                = "message.read"
	EventMessageDelivered           = "message.delivered"
	EventPPVPurchased               = "ppv.purchased"
	EventPPVRefunded                = "ppv.refunded"
	EventSubscriberStarted          = "subscriber.started"
	EventSubscriberRenewed          = "subscriber.renewed"
	EventSubscriberEnded            = "subscriber.ended"
	EventMassMessageDelivered       = "mass_message.delivered"
	EventMassMessageFailed          = "mass_message.failed"
	EventAutomationPaused           = "automation.paused"
	EventLeaseLost                  = "lease.lost"
	EventGrantChanged               = "grant.changed"
	EventAccessRevoked              = "access.revoked"
	EventApprovalRequested          = "approval.requested"
	EventApprovalDecided            = "approval.decided"
	EventLeaseAcquired              = "lease.acquired"
	EventHandoffRequested           = "handoff.requested"
	EventHandoffCompleted           = "handoff.completed"
	EventAutomationResumed          = "automation.resumed"
	EventWebhookEndpointUnreachable = "webhook.endpoint_unreachable"
	// EventBuyerInterest: a buyer showed interest in the creator (BuyerInterestEventData). It reaches only a token that
	// holds read:buyer_interest; its OccurredAt and PublishedAt are rounded down to the start of the UTC hour.
	EventBuyerInterest = "buyer.interest"
)

const (
	EventTipReceived                = "tip.received"
	EventOrderPaid                  = "order.paid"
	EventOrderDelivered             = "order.delivered"
	EventOrderAccepted              = "order.accepted"
	EventOrderClaimOpened           = "order.claim_opened"
	EventOrderClaimAnswered         = "order.claim_answered"
	EventOrderClaimResolved         = "order.claim_resolved"
	EventOrderRefundRequested       = "order.refund_requested"
	EventOrderRefundRequestDeclined = "order.refund_request_declined"
	EventOrderRefunded              = "order.refunded"
	EventMarketplaceRequestChanged  = "marketplace.request.changed"
	EventMarketplaceMatchChanged    = "marketplace.match.changed"
	EventMarketplaceProposalChanged = "marketplace.proposal.changed"
	EventMarketplaceDealAccepted    = "marketplace.deal.accepted"
	EventContentPublished           = "content.published"
	EventContentRetracted           = "content.retracted"
	EventContentRemoved             = "content.removed"
	EventContentReviewDecided       = "content.review_decided"
	EventCommentCreated             = "comment.created"
	EventCommentDeleted             = "comment.deleted"
	EventMediaQuarantined           = "media.quarantined"
	EventMediaReleased              = "media.released"
	EventMediaBytesLost             = "media.bytes_lost"
)

// Message receipts — DirectMessage.receipt and MessageStatus.receipt use exactly these words, as do the
// message.delivered / message.read events: `sent` = the row committed, `delivered` = the fan client's delivery ACK,
// `read` = the fan's read watermark. `purchased` is NOT a receipt: it is `paid.purchased` of a paid message
// (MessageStatusWord folds the four into one word).
const (
	ReceiptSent      = "sent"
	ReceiptDelivered = "delivered"
	ReceiptRead      = "read"
	// StatusPurchased is the word MessageStatusWord answers for a paid message the buyer bought.
	StatusPurchased = "purchased"
)

// Standard Webhooks.
const (
	webhookIDHeader        = "webhook-id"
	webhookTimestampHeader = "webhook-timestamp"
	webhookSignatureHeader = "webhook-signature"
	webhookSecretPrefix    = "whsec_"
	webhookSignatureV1     = "v1"
	// WebhookScheme is the manifest's name for the scheme.
	WebhookScheme = "standard-webhooks-v1"
)

// ── REALTIME ──────────────────────────────────────────────────────────────────────────────────────────────────────

// RealtimeProtocolVersion is the frame protocol version this SDK speaks.
const RealtimeProtocolVersion = 1

// Frame types. Client → server: hello, subscribe, unsubscribe, ping, ack.
const (
	frameHello        = "hello"
	frameWelcome      = "welcome"
	frameSubscribe    = "subscribe"
	frameSubscribed   = "subscribed"
	frameUnsubscribe  = "unsubscribe"
	frameUnsubscribed = "unsubscribed"
	frameEvent        = "event"
	frameError        = "error"
	framePing         = "ping"
	framePong         = "pong"
	frameAck          = "ack"
)

// Hello payload fields. `principal: "application"` selects the integration-application principal explicitly — never by
// the token's shape; refused together with `agencyId`.
const (
	helloPrincipalApplication = "application"
)

// Realtime error codes carried by an `error` frame.
const (
	RealtimeErrInvalidFrame               = "INVALID_FRAME"
	RealtimeErrSubscriptionLimitExceeded  = "SUBSCRIPTION_LIMIT_EXCEEDED"
	RealtimeErrUnsupportedProtocolVersion = "UNSUPPORTED_PROTOCOL_VERSION"
	RealtimeErrUnauthenticated            = "UNAUTHENTICATED"
	RealtimeErrInternal                   = "INTERNAL_ERROR"
	RealtimeErrSessionRevoked             = "SESSION_REVOKED"
	RealtimeErrResumeRejected             = "RESUME_REJECTED"
	RealtimeErrAckInvalid                 = "ACK_INVALID"
	RealtimeErrSubscriptionRevoked        = "SUBSCRIPTION_REVOKED"
)

// Close reasons. Both transports map their numeric codes onto these names.
const (
	CloseClientClosed               = "CLIENT_CLOSED"
	CloseHandshakeTimeout           = "HANDSHAKE_TIMEOUT"
	CloseUnauthenticated            = "UNAUTHENTICATED"
	CloseProtocolVersionUnsupported = "PROTOCOL_VERSION_UNSUPPORTED"
	CloseProtocolViolation          = "PROTOCOL_VIOLATION"
	CloseFrameTooLarge              = "FRAME_TOO_LARGE"
	CloseConnectionLifetimeExceeded = "CONNECTION_LIFETIME_EXCEEDED"
	CloseServerShutdown             = "SERVER_SHUTDOWN"
	CloseInternalError              = "INTERNAL_ERROR"
	CloseConnectionTooSlow          = "CONNECTION_TOO_SLOW"
	// ClosePeerGone is WebTransport-only (WTRP reason 0): the edge gave up on the peer.
	ClosePeerGone = "PEER_GONE"
)

// nonRetryableCloseReasons are CLOSE_REASON_CONTRACTS entries with retryable=false: the same inputs cannot succeed.
// UNAUTHENTICATED is retried only after a NEW token was obtained (see RealtimeClient).
var nonRetryableCloseReasons = map[string]bool{
	CloseUnauthenticated:            true,
	CloseProtocolVersionUnsupported: true,
	CloseProtocolViolation:          true,
	CloseFrameTooLarge:              true,
}

// webSocketCloseReasons is WS_CLOSE_CODES inverted: RFC 6455 close code → close reason.
var webSocketCloseReasons = map[int]string{
	1000: CloseClientClosed,
	1001: CloseServerShutdown,
	4400: CloseProtocolViolation,
	4401: CloseUnauthenticated,
	4406: CloseProtocolVersionUnsupported,
	4408: CloseHandshakeTimeout,
	4413: CloseFrameTooLarge,
	4429: CloseConnectionTooSlow,
	4440: CloseConnectionLifetimeExceeded,
	4500: CloseInternalError,
}

// webTransportCloseReasons is the WTRP CloseReason vocabulary: WebTransport session error code → close reason.
var webTransportCloseReasons = map[uint32]string{
	0:  ClosePeerGone,
	1:  CloseClientClosed,
	2:  CloseHandshakeTimeout,
	3:  CloseUnauthenticated,
	4:  CloseProtocolVersionUnsupported,
	5:  CloseProtocolViolation,
	6:  CloseFrameTooLarge,
	7:  CloseConnectionLifetimeExceeded,
	8:  CloseServerShutdown,
	9:  CloseInternalError,
	10: CloseConnectionTooSlow,
}

// Resume rejection reasons reported in welcome.payload.resume.reason (RESUME_REJECTIONS).
const (
	resumeUnknownToken     = "unknown_token"
	resumeIdentityMismatch = "identity_mismatch"
	resumeRevoked          = "revoked"
	resumeMalformed        = "malformed"
)

// Realtime bounds mirrored from the server defaults.
const (
	realtimeMaxClientFrameBytes = 65536    // DEFAULT_MAX_FRAME_BYTES: the client never mints anything larger
	realtimeMaxServerFrameBytes = 1 << 20  // WTRP MaxNegotiableFrameBytes: the most a server may be configured to send
	realtimeMaxResumeCursors    = 128      // DEFAULT_MAX_RESUME_CURSORS
	realtimeMaxChannelsPerFrame = 32       // DEFAULT_MAX_CHANNELS_PER_FRAME
	realtimeMaxChannelRefLength = 128      // MAX_CHANNEL_REF_LENGTH
	realtimeSeqNone             = int64(0) // SEQ_NONE
	realtimeSeqFirst            = int64(1) // SEQ_FIRST
)

// RealtimeWebTransportProtocol is the application protocol the realtime edge offers over WebTransport
// (PFCP_EDGE_APPLICATION_PROTOCOLS default).
const RealtimeWebTransportProtocol = "pfcp-realtime.v1"

// ApplicationChannel is the realtime channel carrying an application's events: `partner:application:<applicationId>`:
// the ONE channel an application may hold; every other channel is denied.
//
// The OAuth client_id is a separate opaque string and is never used here. The realtime client validates the resulting
// channel exactly as the server does (frame.go isChannelRef).
func ApplicationChannel(applicationID string) string {
	return strings.Replace(applicationChannelTemplate, "{applicationId}", applicationID, 1)
}

// applicationChannelTemplate is the application channel as AsyncAPI names it (channels.partnerApplication.address).
const applicationChannelTemplate = "partner:application:{applicationId}"

// buildPath fills `{name}` placeholders of a path template with path-escaped values given as name/value pairs. An
// empty value is refused: "/accounts//conversations" would address a different resource than the caller meant.
func buildPath(template string, pairs ...string) (string, error) {
	if len(pairs)%2 != 0 {
		return "", fmt.Errorf("evvapartner: buildPath(%q): odd number of arguments", template)
	}
	out := template
	for i := 0; i < len(pairs); i += 2 {
		name, value := pairs[i], pairs[i+1]
		if value == "" {
			return "", fmt.Errorf("evvapartner: %s must not be empty", name)
		}
		placeholder := "{" + name + "}"
		if !strings.Contains(out, placeholder) {
			return "", fmt.Errorf("evvapartner: buildPath(%q): no {%s} placeholder", template, name)
		}
		out = strings.ReplaceAll(out, placeholder, url.PathEscape(value))
	}
	if strings.Contains(out, "{") {
		return "", fmt.Errorf("evvapartner: buildPath(%q): unfilled placeholder", template)
	}
	return out, nil
}

// ── THE OPERATION TABLE AND THE CONTRACT MANIFEST ─────────────────────────────────────────────────────────────────
//
// Every operation the SDK calls is one op* value of contract_gen.go; resources take METHOD and PATH from it, so
// contract-manifest.json — the same shape in every official EVVA Partner SDK, pinned to ContractManifest by
// parity_test.go — says exactly what the SDK sends.

// Operation status, for the APPLICATION principal this SDK authenticates as.
const (
	// StatusServed: the operation is open to integration applications.
	StatusServed = "SERVED"
	// StatusProposed: planned for applications, not callable with an application token yet.
	StatusProposed = "PROPOSED"
)

type contractOperation struct {
	ID     string
	Method string
	Path   string
	Status string
	Access string
	Scopes []string
	// IdempotencyKey: openapi declares the Idempotency-Key header for the operation. Parity rule: only such a mutation
	// carries a key — and is retried; any other mutation is sent once, never retried (its outcome after a lost answer is
	// the caller's to check), whatever RequestOption asks.
	IdempotencyKey bool
	// IdempotencyKeyRequired: the header is required — the call never goes out without a key.
	IdempotencyKeyRequired bool
	// ApprovalScope / ApprovalFields: "operation" — every call needs a person's approval (Access "conditional");
	// "fields" — only a request that sets a sensitive field (ApprovalFields, when the specification lists them).
	ApprovalScope  string
	ApprovalFields []string
}

// OperationInfo describes one Partner API operation this SDK calls (from the generated operation table).
type OperationInfo struct {
	// OperationID is the OpenAPI operationId; the API method of the same name (upper-cased first letter) calls it.
	OperationID string
	Method      string
	Path        string
	// Status is StatusServed or StatusProposed (for an APPLICATION token).
	Status           string
	RequiresApproval bool
	// Scopes are the application scopes the operation needs (the server decides; informational).
	Scopes []string
	// IdempotencyKey: the operation takes an Idempotency-Key, so the SDK sends one (generated unless WithIdempotencyKey)
	// and retries it safely; a mutation without one is attempted once.
	IdempotencyKey bool
	// IdempotencyKeyRequired: the API refuses the call without a key (400 IDEMPOTENCY_KEY_REQUIRED); the SDK always
	// sends one and refuses WithoutIdempotencyKey. To re-send an approved call, reuse the key of the first attempt.
	IdempotencyKeyRequired bool
	// ApprovalScope is "operation" (every call needs a person's approval: RequiresApproval), "fields" (only a request
	// that sets a sensitive field — ApprovalFields, when the specification lists them) or "" (never).
	ApprovalScope  string
	ApprovalFields []string
}

// Operations lists every operation of the table, sorted by operationId — e.g. to compare with Capabilities.
func Operations() []OperationInfo {
	out := make([]OperationInfo, 0, len(contractOperations))
	for _, op := range contractOperations {
		out = append(out, OperationInfo{OperationID: op.ID, Method: op.Method, Path: op.Path, Status: op.Status,
			RequiresApproval: op.Access == "conditional", Scopes: append([]string(nil), op.Scopes...), IdempotencyKey: op.IdempotencyKey,
			IdempotencyKeyRequired: op.IdempotencyKeyRequired, ApprovalScope: op.ApprovalScope,
			ApprovalFields: append([]string(nil), op.ApprovalFields...)})
	}
	return out
}

// eventTypes is every event type of envelope v1.
var eventTypes = []string{
	EventConversationCreated, EventMessageReceived, EventMessageSent, EventMessageRead, EventMessageDelivered,
	EventPPVPurchased, EventPPVRefunded, EventSubscriberStarted, EventSubscriberRenewed, EventSubscriberEnded,
	EventTipReceived, EventOrderPaid, EventOrderDelivered, EventOrderAccepted, EventOrderClaimOpened,
	EventOrderClaimAnswered, EventOrderClaimResolved, EventOrderRefundRequested, EventOrderRefundRequestDeclined,
	EventOrderRefunded, EventMarketplaceRequestChanged, EventMarketplaceMatchChanged, EventMarketplaceProposalChanged,
	EventMarketplaceDealAccepted, EventContentPublished, EventContentRetracted, EventContentRemoved,
	EventContentReviewDecided, EventCommentCreated, EventCommentDeleted, EventMediaQuarantined, EventMediaReleased,
	EventMediaBytesLost, EventMassMessageDelivered, EventMassMessageFailed, EventAutomationPaused, EventLeaseLost,
	EventLeaseAcquired, EventHandoffRequested, EventHandoffCompleted, EventAutomationResumed, EventGrantChanged,
	EventAccessRevoked, EventApprovalRequested, EventApprovalDecided, EventWebhookEndpointUnreachable, EventBuyerInterest,
}

// frameTypes is every realtime frame type.
var frameTypes = []string{
	frameHello, frameWelcome, frameSubscribe, frameSubscribed, frameUnsubscribe, frameUnsubscribed, frameEvent,
	frameError, framePing, framePong, frameAck,
}

// Informational: the server decides. Off by default: every money:*, delete:* and write:orders:fulfilment, and
// read:buyer_interest.
var ApplicationScopes = []string{
	"read:profile", "write:profile",
	"read:messages", "write:messages", "write:messages:automated", "write:messages:operator", "write:messages:view_once",
	"write:blocks", "write:reports",
	"read:subscribers", "write:subscribers", "read:subscribers:spend", "read:presence", "read:notes", "write:notes",
	"read:buyer_context", "read:receipts", "read:buyer_interest",
	"read:content", "write:content", "delete:content", "delete:comments", "delete:storefront_link",
	"read:media", "write:media", "delete:media", "money:media",
	"read:analytics", "read:revenue", "write:goals",
	"read:links", "write:links",
	"money:subscription", "money:storefront",
	"read:mass_messages", "write:mass_messages", "read:ice_breaker", "write:ice_breaker",
	"read:automations", "write:automations", "write:automations:enable", "write:paid_messages",
	"read:marketplace", "write:marketplace", "money:marketplace",
	"read:orders", "write:orders", "write:orders:fulfilment",
	"read:ai", "write:ai", "write:ai:voice",
}

// ManifestSDK names this SDK in contract-manifest.json.
const ManifestSDK = "go"

// ManifestOperation is one operation entry of the contract manifest.
type ManifestOperation struct {
	OperationID string `json:"operationId"`
	Method      string `json:"method"`
	Path        string `json:"path"`
	Status      string `json:"status"`
}

// ManifestEvent is one event entry of the contract manifest.
type ManifestEvent struct {
	Name string `json:"name"`
}

// Manifest is the shape every official SDK ships as contract-manifest.json (TypeScript, Python, Go, PHP — identical
// apart from sdk/version). Lists are sorted (operations by operationId, the rest by value).
type Manifest struct {
	SDK        string              `json:"sdk"`
	Version    string              `json:"version"`
	Operations []ManifestOperation `json:"operations"`
	Events     []ManifestEvent     `json:"events"`
	Realtime   ManifestRealtime    `json:"realtime"`
	Webhooks   ManifestWebhooks    `json:"webhooks"`
}

// ManifestRealtime lists the realtime channels the SDK subscribes to and the frame types it speaks.
type ManifestRealtime struct {
	Channels   []string `json:"channels"`
	FrameTypes []string `json:"frameTypes"`
}

// ManifestWebhooks names the webhook signature scheme.
type ManifestWebhooks struct {
	Scheme string `json:"scheme"`
}

// ContractManifest is the manifest of THIS SDK, computed from the tables above — contract-manifest.json must equal it.
func ContractManifest() Manifest {
	ops := make([]ManifestOperation, 0, len(contractOperations))
	for _, op := range contractOperations {
		ops = append(ops, ManifestOperation{OperationID: op.ID, Method: op.Method, Path: op.Path, Status: op.Status})
	}
	sort.Slice(ops, func(i, j int) bool { return ops[i].OperationID < ops[j].OperationID })
	names := append([]string(nil), eventTypes...)
	sort.Strings(names)
	events := make([]ManifestEvent, 0, len(names))
	for _, name := range names {
		events = append(events, ManifestEvent{Name: name})
	}
	frames := append([]string(nil), frameTypes...)
	sort.Strings(frames)
	return Manifest{
		SDK:        ManifestSDK,
		Version:    Version,
		Operations: ops,
		Events:     events,
		Realtime:   ManifestRealtime{Channels: []string{applicationChannelTemplate}, FrameTypes: frames},
		Webhooks:   ManifestWebhooks{Scheme: WebhookScheme},
	}
}
