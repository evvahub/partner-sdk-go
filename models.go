package evvapartner

import (
	"encoding/json"
	"strconv"
	"time"

	"go.evvahub.com/partner/model"
)

// Response models of the ergonomic services. Unknown fields are ignored, so additive API changes never break a deployed
// SDK.

// Application is the authenticated application (GET /partner/v1/app/me). The wire body is nested —
// {application: {id, name, clientId, status, environment, allowedScopes, createdAt, lastUsedAt}, agency: {id},
// environment, scopes, rateLimits} (model.ApplicationMe; API.GetApplicationMe returns it as served) — and
// UnmarshalJSON flattens it; the TypeScript and Python SDKs read the same fields (`me.application.id`,
// `application_id_of`).
type Application struct {
	// ID is the application's public id (CUID/UUID): it names the realtime channel. It is NOT the OAuth client_id.
	ID            string
	Name          string
	ClientID      string
	Status        string
	AgencyID      string
	Environment   string // LIVE | SANDBOX
	AllowedScopes []string
	// Scopes is what THIS token may do: its scopes narrowed to the application's allowed scopes.
	Scopes     []string
	CreatedAt  *time.Time
	LastUsedAt *time.Time
	RateLimits json.RawMessage
}

// UnmarshalJSON reads the served /app/me body.
func (a *Application) UnmarshalJSON(b []byte) error {
	var wire struct {
		Application struct {
			ID            string     `json:"id"`
			Name          string     `json:"name"`
			ClientID      string     `json:"clientId"`
			Status        string     `json:"status"`
			Environment   string     `json:"environment"`
			AllowedScopes []string   `json:"allowedScopes"`
			CreatedAt     *time.Time `json:"createdAt"`
			LastUsedAt    *time.Time `json:"lastUsedAt"`
		} `json:"application"`
		Agency struct {
			ID string `json:"id"`
		} `json:"agency"`
		Environment string          `json:"environment"`
		Scopes      []string        `json:"scopes"`
		RateLimits  json.RawMessage `json:"rateLimits"`
	}
	if err := json.Unmarshal(b, &wire); err != nil {
		return err
	}
	*a = Application{
		ID: wire.Application.ID, Name: wire.Application.Name, ClientID: wire.Application.ClientID,
		Status: wire.Application.Status, AgencyID: wire.Agency.ID, Environment: firstNonEmpty(wire.Environment, wire.Application.Environment),
		AllowedScopes: wire.Application.AllowedScopes, Scopes: wire.Scopes, CreatedAt: wire.Application.CreatedAt,
		LastUsedAt: wire.Application.LastUsedAt, RateLimits: wire.RateLimits,
	}
	return nil
}

type (
	Capabilities = model.Capabilities
	// Conditional: executes only after an action approval.
	CapabilityOperation = model.CapabilityOperation

	// Account is a creator assigned to the application (GET /partner/v1/accounts). CreatorID — immutable — is the key;
	// Handle is display-only, read-only for applications and may change. GrantScopes are the scopes the creator's consent
	// gives this application.
	Account = model.Account

	// Conversation is one inbox row. Counterpart.BuyerRef is THIS application's pairwise pseudonym of the buyer: stable
	// for (application, creator) across tokens, reconnects and replays; different for every other application and creator;
	// never a platform id.
	Conversation = model.ConversationInboxRow
	// ConversationContext is what the application may know about the buyer of a conversation: the buyerRef, a display
	// label, subscriber state and spend tier.
	ConversationContext = model.BuyerContext
	// ReadState is the answer of MarkRead: the conversation's unread state after the call.
	ReadState = model.MarkReadResult

	// Message is one message of a conversation (the REST DTO, model.DirectMessage). MessageStatusWord folds both into one
	// word. SenderBuyerRef is the buyer's pairwise pseudonym on a message the buyer wrote.
	Message = model.DirectMessage
	// MessageStatus is GET …/messages/{messageId}/status: the receipt and, for a paid message, its terms with
	// `purchased` — the same names as Message.
	MessageStatus = model.MessageStatus
	// MessageMedia is an attachment as rendered in a message.
	MessageMedia = model.MessageMedia
	// PaidInfo is the price facet of a paid message: PriceMinor is minor units as a DECIMAL STRING, never a float;
	// Purchased is the seller's answer to "did it sell".
	PaidInfo = model.PaidMessageTerms

	// MediaAsset is one row of a creator's media list (listMediaAssets): MediaAssetID, kind, status, MIME type, size
	// (a decimal string) and creation time, plus the vault projection the list now answers with (moderation and
	// lifecycle state, update time and a derivative preview).
	MediaAsset = model.VaultAsset
	// UploadedAsset is the asset an upload created (finalizeUploadSession): usually still being processed.
	UploadedAsset = model.FinalizedUploadAsset
	// FetchGrant is a short-lived, principal-bound grant to fetch ONE rendition of an asset. Its URL is the API's own
	// fetchMediaAssetBytes route: redeem it with the same credential (MediaService.Download does).
	FetchGrant = model.MediaFetchGrant

	// MassMessage is a mass message (campaign) as the studio shows it.
	MassMessage = model.MassMessage
	// AutomationRule is a message automation (welcome, re-engagement, …) as the API returns it.
	AutomationRule = model.MessageAutomationRule
)

// MessageStatusWord is the single status word of a message the creator's side sent — "purchased" when its paid facet
// sold, else its receipt ("read", "delivered", "sent") — or "" for a message without a receipt (the fan's own). The
// words are the REST DTO's; the feed's message.delivered / message.read events and ppv.purchased say the same.
func MessageStatusWord(receipt *string, paid *model.PaidMessageTerms) string {
	if paid != nil && paid.Purchased != nil && *paid.Purchased {
		return StatusPurchased
	}
	if receipt == nil {
		return ""
	}
	return *receipt
}

// Money is an amount in minor units (a decimal string, so no precision is ever lost) and an ISO 4217 currency.
type Money struct {
	Minor    string `json:"minor"`
	Currency string `json:"currency"`
}

// MinorUnits builds Money from an integer amount of minor units (e.g. cents).
func MinorUnits(minor int64, currency string) Money {
	return Money{Minor: strconv.FormatInt(minor, 10), Currency: currency}
}

// FencingToken is the token of a conversation lease. Send it with every reply made under the lease; the API refuses a
// reply whose token is superseded (409 STALE_FENCING_TOKEN). It is OPAQUE and specific to your application:
// compare tokens for equality only, never by size or order. A decimal string (`^[1-9][0-9]{0,15}$`; a JSON integer is
// tolerated).
type FencingToken string

// UnmarshalJSON accepts a JSON number or string.
func (f *FencingToken) UnmarshalJSON(b []byte) error {
	if len(b) > 0 && b[0] == '"' {
		var s string
		if err := json.Unmarshal(b, &s); err != nil {
			return err
		}
		*f = FencingToken(s)
		return nil
	}
	var n json.Number
	if err := json.Unmarshal(b, &n); err != nil {
		return err
	}
	*f = FencingToken(n.String())
	return nil
}

// MarshalJSON always writes the token as an opaque JSON string (aligned with the TypeScript SDK).
func (f FencingToken) MarshalJSON() ([]byte, error) { return json.Marshal(string(f)) }

// FencingToken is a decimal string: pass it back verbatim.
type Lease struct {
	ConversationID string       `json:"conversationId"`
	FencingToken   FencingToken `json:"fencingToken"`
	ExpiresAt      time.Time    `json:"expiresAt"`
	// Holder is APPLICATION or STAFF.
	Holder    string `json:"holder,omitempty"`
	HeldByYou bool   `json:"heldByYou"`
	Released  bool   `json:"released"`
}

// LeaseReleased is the answer of a release: {conversationId, released: true}.
type LeaseReleased = model.ConversationLeaseReleased

// ConversationCoordination is GET …/lease: who handles the conversation now — the lease, the automation pause
// (Reason HUMAN_REPLIED until ResumesAt, or HANDED_TO_HUMAN until a person hands it back) and a pending handoff.
type ConversationCoordination = model.ConversationCoordination

// HandoffResult is the answer of Handoff: Status HANDED_TO_HUMAN for an application's handoff.
type HandoffResult = model.HandoffResult

// Buyer interest (read:buyer_interest): which buyers showed interest in a creator, and first contact with them
// (BuyerInterestService). Every instant is rounded down to the start of its UTC hour.
type (
	// BuyerInterestSignal is what a buyer did: data.signal of buyer.interest, the keys of BuyerInterestSummary.Signals and
	// the filter of BuyerInterestService.List. Ignore a value you do not know: new signals can be added within v1.
	BuyerInterestSignal = model.BuyerInterestSignal
	// BuyerContactRefusal is why a buyer may not be contacted first: BuyerInterestSummary.Contact.Reason, and
	// ContactRefusal(err) when OpenConversation is refused.
	BuyerContactRefusal = model.BuyerContactRefusal
	// BuyerInterestSummary is one buyer's interest in the creator over the window: the buyer's pairwise BuyerRef (FanRef
	// is always nil for an application), the first and last interest, a count and last instant per signal, whether the
	// buyer follows or subscribes, the creator's conversation with them (nil when there is none yet), and Contact —
	// whether OpenConversation would be accepted now, and if not, why.
	BuyerInterestSummary = model.BuyerInterestSummary
	// BuyerInterestDetail is one buyer's interest: the summary and one entry per UTC day and signal, newest day first.
	BuyerInterestDetail = model.BuyerInterestDetail
	// BuyerInterestDay is one UTC day of one signal: its count and last instant.
	BuyerInterestDay = model.BuyerInterestDay
	// BuyerConversationOpened is the answer of OpenConversation: the conversation, Opened (this call opened it) and
	// ColdContact (it counted against the daily first-contact limits) — both false for an existing conversation.
	BuyerConversationOpened = model.BuyerConversationOpened
)

// The buyer-interest signals.
const (
	BuyerInterestSignalProfileViewed = model.BuyerInterestSignalProfileViewed // opened the profile; once per buyer, creator and UTC day
	BuyerInterestSignalFollowed      = model.BuyerInterestSignalFollowed
	BuyerInterestSignalUnfollowed    = model.BuyerInterestSignalUnfollowed
	BuyerInterestSignalContentLiked  = model.BuyerInterestSignalContentLiked // liked one of the creator's posts
	BuyerInterestSignalCommentLiked  = model.BuyerInterestSignalCommentLiked // liked a comment under a post or on the profile
	BuyerInterestSignalContentSaved  = model.BuyerInterestSignalContentSaved
	BuyerInterestSignalCreatorSaved  = model.BuyerInterestSignalCreatorSaved // reserved: nothing produces it yet
	BuyerInterestSignalCommented     = model.BuyerInterestSignalCommented    // commented on a post or on the profile
)

// Why a buyer may not be contacted first. The buyer's own choices are checked first, then the window.
const (
	BuyerContactRefusalNoRecentInterest   = model.BuyerContactRefusalNoRecentInterest   // no interest within the first-contact window (14 days by default)
	BuyerContactRefusalActivitySharingOff = model.BuyerContactRefusalActivitySharingOff // the buyer turned off sharing their activity with creators
	BuyerContactRefusalBlocked            = model.BuyerContactRefusalBlocked            // a block, in either direction
	BuyerContactRefusalMuted              = model.BuyerContactRefusalMuted              // the buyer muted the creator
	BuyerContactRefusalPromotionalOptOut  = model.BuyerContactRefusalPromotionalOptOut  // the buyer opted out of the creator's promotional messages
)
