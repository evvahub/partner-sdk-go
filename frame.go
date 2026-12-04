package evvapartner

import (
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"strings"
	"time"
)

// ── THE REALTIME WIRE ENVELOPE ────────────────────────────────────────────────────────────────────────────────────
//
// Eight fields on every frame; channel, seq and correlationId are explicit null rather than absent. One JSON object per
// WebSocket text message; on WebTransport one `uint32 big-endian length || JSON` record on a single bidirectional
// stream. Unknown extra fields are ignored in both directions: that is how the protocol grows without a version bump.

// frame is one realtime frame.
type frame struct {
	ProtocolVersion int             `json:"protocolVersion"`
	Type            string          `json:"type"`
	FrameID         string          `json:"frameId"`
	SentAt          string          `json:"sentAt"`
	Channel         *string         `json:"channel"`
	Seq             *int64          `json:"seq"`
	CorrelationID   *string         `json:"correlationId"`
	Payload         json.RawMessage `json:"payload"`
}

var (
	framePattern            = regexp.MustCompile(`^[A-Za-z0-9._-]{1,64}$`)
	canonicalInstantPattern = regexp.MustCompile(`^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d{3}Z$`)
	channelResourcePattern  = regexp.MustCompile(`^[a-z][a-z0-9_]{0,31}$`)
)

// canonicalInstant formats t exactly as Date.prototype.toISOString does: UTC, three fractional digits, literal Z.
func canonicalInstant(t time.Time) string {
	return t.UTC().Format("2006-01-02T15:04:05.000Z")
}

var serverFrameTypes = map[string]bool{
	frameWelcome: true, frameSubscribed: true, frameUnsubscribed: true, frameEvent: true, frameError: true, framePong: true,
}

// buildClientFrame mints a client frame. seq requires a channel (the server's own cross-field rule).
func buildClientFrame(typ, frameID string, channel *string, seq *int64, payload any, now time.Time) ([]byte, error) {
	if !framePattern.MatchString(frameID) {
		return nil, errors.New("evvapartner: frameId must be 1-64 chars of [A-Za-z0-9._-]")
	}
	if seq != nil && channel == nil {
		return nil, errors.New("evvapartner: seq requires a channel")
	}
	if payload == nil {
		payload = struct{}{}
	}
	raw, err := json.Marshal(payload)
	if err != nil {
		return nil, err
	}
	b, err := json.Marshal(frame{
		ProtocolVersion: RealtimeProtocolVersion,
		Type:            typ,
		FrameID:         frameID,
		SentAt:          canonicalInstant(now),
		Channel:         channel,
		Seq:             seq,
		CorrelationID:   nil,
		Payload:         raw,
	})
	if err != nil {
		return nil, err
	}
	if len(b) > realtimeMaxClientFrameBytes {
		return nil, fmt.Errorf("evvapartner: realtime frame of %d bytes exceeds %d", len(b), realtimeMaxClientFrameBytes)
	}
	return b, nil
}

func parseServerFrame(raw []byte) (*frame, error) {
	var probe struct {
		ProtocolVersion *int            `json:"protocolVersion"`
		Type            string          `json:"type"`
		FrameID         string          `json:"frameId"`
		SentAt          string          `json:"sentAt"`
		Channel         *string         `json:"channel"`
		Seq             *int64          `json:"seq"`
		CorrelationID   *string         `json:"correlationId"`
		Payload         json.RawMessage `json:"payload"`
	}
	if err := json.Unmarshal(raw, &probe); err != nil {
		return nil, fmt.Errorf("malformed frame: %w", err)
	}
	if probe.ProtocolVersion == nil {
		return nil, errors.New("frame without protocolVersion")
	}
	if !serverFrameTypes[probe.Type] {
		return nil, fmt.Errorf("unexpected frame type %q", probe.Type)
	}
	if !framePattern.MatchString(probe.FrameID) {
		return nil, errors.New("invalid frameId")
	}
	if !canonicalInstantPattern.MatchString(probe.SentAt) {
		return nil, errors.New("invalid sentAt")
	}
	if probe.Seq != nil && (*probe.Seq < realtimeSeqNone || *probe.Seq > 1<<53-1) {
		return nil, errors.New("invalid seq")
	}
	if probe.Seq != nil && probe.Channel == nil {
		return nil, errors.New("seq without channel")
	}
	payload := probe.Payload
	if len(payload) == 0 || payload[0] != '{' {
		payload = json.RawMessage(`{}`)
	}
	return &frame{
		ProtocolVersion: *probe.ProtocolVersion,
		Type:            probe.Type,
		FrameID:         probe.FrameID,
		SentAt:          probe.SentAt,
		Channel:         probe.Channel,
		Seq:             probe.Seq,
		CorrelationID:   probe.CorrelationID,
		Payload:         payload,
	}, nil
}

// Server: kernel CUID_PATTERN / UUID_PATTERN — a channel ref must be one of them.
var (
	cuidPattern = regexp.MustCompile(`^c[a-z0-9]{24}$`)
	uuidPattern = regexp.MustCompile(`^(?i)[0-9a-f]{8}-[0-9a-f]{4}-[1-8][0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$`)
)

// isPublicReference mirrors the server's isPublicReference: a CUID or a UUID.
func isPublicReference(ref string) bool {
	return cuidPattern.MatchString(ref) || uuidPattern.MatchString(ref)
}

// isChannelRef validates a channel the way the server's channel grammar does: `<domain>:<resource>:<ref>`, bounded
// length, a lower-case resource and a public-reference ref. The domain is not checked against MODULE_REGISTRY: the
// server decides, and answers a domain it does not know as `denied`.
func isChannelRef(ch string) bool {
	if ch == "" || len(ch) > realtimeMaxChannelRefLength {
		return false
	}
	parts := strings.Split(ch, ":")
	if len(parts) != 3 || parts[0] == "" {
		return false
	}
	return channelResourcePattern.MatchString(parts[1]) && isPublicReference(parts[2])
}

// Payload shapes.

type helloPayload struct {
	Credential string         `json:"credential"`
	Principal  string         `json:"principal"`
	Resume     *resumeRequest `json:"resume,omitempty"`
}

type resumeRequest struct {
	Token   string          `json:"token"`
	Cursors []channelCursor `json:"cursors"`
	// Supersede asks the server to close the connection the token names if it is still open there — this client
	// ignores the late close of a connection it abandoned, which is the condition for asking.
	Supersede bool `json:"supersede"`
}

type channelCursor struct {
	Channel string `json:"channel"`
	Seq     int64  `json:"seq"`
	// Cursor (asyncapi 1.3.0, application channel only): the feed cursor of the last event handled — the server
	// replays from the durable journal after it, independently of the resume token.
	Cursor string `json:"cursor,omitempty"`
}

type welcomePayload struct {
	ConnectionRef   string `json:"connectionRef"`
	ProtocolVersion int    `json:"protocolVersion"`
	Transport       string `json:"transport"`
	Resume          *struct {
		Attempted bool      `json:"attempted"`
		OK        bool      `json:"ok"`
		Reason    string    `json:"reason"`
		Channels  *[]string `json:"channels"`
	} `json:"resume"`
}

type channelsPayload struct {
	Channels []string `json:"channels"`
}

type subscriptionPayload struct {
	Granted []string `json:"granted"`
	Denied  []string `json:"denied"`
}

type errorPayload struct {
	Code              string `json:"code"`
	Detail            string `json:"detail"`
	SupportedVersions []int  `json:"supportedVersions,omitempty"`
	// RetryAfterSeconds comes with SUBSCRIPTION_LIMIT_EXCEEDED.
	RetryAfterSeconds float64 `json:"retryAfterSeconds,omitempty"`
}

var detailChannelPattern = regexp.MustCompile(`channel '([^']+)'`)

// channelOfError reads the channel an error frame concerns: the envelope's, or — for servers that predate the
// envelope channel on RESUME_REJECTED — the one named in the detail.
func channelOfError(f *frame, p errorPayload) string {
	if f.Channel != nil {
		return *f.Channel
	}
	if m := detailChannelPattern.FindStringSubmatch(p.Detail); m != nil {
		return m[1]
	}
	return ""
}
