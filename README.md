# EVVA Partner SDK for Go

Server-side Go SDK for the EVVA Partner API: authenticate an integration application, read inboxes, send text, media
and pay-per-view messages, coordinate with people, and receive events through realtime, the durable feed or webhooks.

- **Documentation:** https://developers.evvahub.com/sdks/go
- **API reference:** https://developers.evvahub.com/api-reference
- **Repository:** https://github.com/evvahub/partner-sdk-go

```go
import evvapartner "go.evvahub.com/partner"
```

> **Status: 0.2.0.** Every operation the Partner API opens to applications — 262 of them — is a typed method, and all
> 47 event types are known with typed data. While the version is 0.y.z, a breaking change raises the minor version.

**Backend only.** The SDK holds your application's client secret or private key. Never ship it, or a token it obtained,
to a browser or a mobile app.

## Installation

```sh
go get go.evvahub.com/partner
go get go.evvahub.com/partner/evvawt   # optional: the WebTransport transport
```

## Requirements

- Go 1.26 or later (`go 1.26` in `go.mod`); supported 1.26 and 1.27, recommended 1.27 — see
  [Supported Go versions](#supported-go-versions). These minimums concern your integration's toolchain only.
- One dependency: [`github.com/coder/websocket`](https://github.com/coder/websocket) (dependency-free, maintained,
  context-aware RFC 6455).
- Optional WebTransport transport in the separate module [`evvawt`](evvawt) (`go.evvahub.com/partner/evvawt`, QUIC).

The import path `go.evvahub.com/partner` is permanent: it does not depend on where the source code is hosted.

## Quickstart

You need the API base URL and your application's `client_id` and `client_secret` (or a registered public key, see
[Authentication](#authentication)). Use sandbox credentials first. Keep them in the environment — never in files you
commit.

```sh
export EVVA_BASE_URL=<API base URL>
export EVVA_CLIENT_ID=<client id>
export EVVA_CLIENT_SECRET=<client secret>
```

### 1. With curl

```sh
# A token (OAuth 2.0 client_credentials; it lives 15 minutes, there is no refresh token — ask for a new one).
TOKEN=$(curl -s -u "$EVVA_CLIENT_ID:$EVVA_CLIENT_SECRET" \
  -d grant_type=client_credentials "$EVVA_BASE_URL/partner/v1/oauth/token" | jq -r .access_token)

# Who am I?
curl -s -H "Authorization: Bearer $TOKEN" "$EVVA_BASE_URL/partner/v1/app/me"
```

### 2. With the SDK

```go
cfg, err := evvapartner.ConfigFromEnv() // EVVA_BASE_URL, EVVA_CLIENT_ID, EVVA_CLIENT_SECRET | EVVA_PRIVATE_KEY_FILE
if err != nil { log.Fatal(err) }
client, err := evvapartner.NewClient(cfg) // safe for concurrent use: create one and share it
if err != nil { log.Fatal(err) }

app, err := client.App.Me(ctx)
fmt.Println(app.ID, app.Environment, app.Scopes)

for account, err := range client.Accounts.List(nil).All(ctx) { // the creators assigned to your application
	if err != nil { log.Fatal(err) }
	fmt.Println(account.CreatorID, account.Handle) // key your data on CreatorID; the handle is for display only
}
```

### 3. Receive messages and reply

```go
checkpoints, _ := evvapartner.NewFileCheckpointStore("./state/checkpoints")
dedup, _ := evvapartner.OpenFileDedupStore("./state/dedup.log")

stream, _ := client.NewEventStream(evvapartner.EventStreamConfig{
	ConsumerID:  "my-bot",
	Checkpoints: checkpoints,
	Dedup:       dedup,
	Handler: func(ctx context.Context, ev *evvapartner.Event) error {
		if ev.Type != evvapartner.EventMessageReceived {
			return nil
		}
		var data evvapartner.MessageEventData
		if err := ev.DecodeData(&data); err != nil {
			return err
		}
		_, err := client.Messages.SendText(ctx, ev.CreatorID, data.ConversationID, "Thanks for your message!",
			evvapartner.WithIdempotencyKey("reply-"+data.MessageID)) // a redelivered event cannot reply twice
		return err // nil acknowledges the event; an error has it delivered again
	},
})
ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
defer stop()
log.Fatal(stream.Run(ctx)) // returns nil after a graceful stop
```

Complete programs are in [`examples/`](examples) (their own module, so their dependencies never reach yours):

| Example | Shows |
|---|---|
| [`connect`](examples/connect) | minimal connection |
| [`receive`](examples/receive) | realtime + durable feed with file stores, graceful SIGTERM |
| [`send-text`](examples/send-text) | idempotency key, conditional send (`ExpectedLastMessageID`) |
| [`send-media`](examples/send-media) | streamed upload (multipart for a large file), wait for the asset to be ready, then send |
| [`send-ppv`](examples/send-ppv) | pay-per-view with a free sample |
| [`lease-handoff`](examples/lease-handoff) | `HoldLease` → reply under the lease (the fencing token is attached for you), or hand off to a person |
| [`replay`](examples/replay) | replay the feed after a cursor into a separate consumer |
| [`webhook-nethttp`](examples/webhook-nethttp), [`webhook-gin`](examples/webhook-gin) | webhook verification and `eventId` dedup in a PERSISTENT store that survives a restart (`webhook-nethttp` also shuts down gracefully) |
| [`smoke`](examples/smoke) | smoke test of a deployment from a clean project |

## The whole API: `client.API`

The services (`Messages`, `Conversations`, `Media`, …) are the ergonomic layer: pagers, defaults, uploads, leases, the
feed. **Every** operation of the Partner API that is open to applications is also one method of `client.API`, named
after its OpenAPI `operationId` and generated from the Partner API OpenAPI document ([`api_gen.go`](api_gen.go)), with
the request, response and query types of package [`model`](model) ([`model/model_gen.go`](model/model_gen.go)):

```go
import "go.evvahub.com/partner/model"

page, err := client.API.ListMarketplaceListings(ctx, creatorID, &model.ListMarketplaceListingsParams{State: "PUBLISHED", Limit: 50})
_, err = client.API.ScheduleContent(ctx, creatorID, contentID, model.ScheduleContentRequest{ScheduledAt: at})
_, err = client.API.UpdateAccountProfile(ctx, creatorID, model.UpdateProfileRequest{Bio: model.Null[string]()}) // clears it
```

- Arguments: the context, the path parameters in path order, a `*model.<Op>Params` for the query string (nil for
  none), the body (a model type), then `RequestOption`s. A `model.Nullable[T]` field is left out, a value
  (`model.Value(v)`) or an explicit `null` (`model.Null[T]()`); optional fields are pointers (`model.Ptr(v)`).
- Every call goes through the same request loop as the services: token, `X-Request-Id`, `Idempotency-Key` where the
  operation declares it, safe retries with full jitter honouring `Retry-After`, typed errors.
- **Operations that need approval** (money, deletes, blocks, fulfilment, some AI actions, …;
  `OperationInfo.RequiresApproval` in `evvapartner.Operations()`) answer `202 APPROVAL_REQUIRED` as
  `*ApprovalRequiredError` until a person approved them: re-send the same call, under the same `Idempotency-Key`, with
  `WithApprovalID(err.ApprovalID)` once the `approval.decided` event says so. `OperationInfo.ApprovalScope` says which:
  `operation` (every call), `fields` (only a request that sets a sensitive field — `ApprovalFields`, e.g. `viewOnce` /
  `expiresAt` on a send, a price) or none. An approval is bound to its request: another amount, currency or key is
  refused (`APPROVAL_MISMATCH`, `APPROVAL_CONSUMED`); a queued paid broadcast's price is locked (`QUEUED_PRICE_LOCKED`).
- **Per-call headers**: `WithHeader(name, value)` adds a header to one call (`X-Creator-Id`, …). A reserved header —
  `evvapartner.ReservedHeaders()`: Authorization, Idempotency-Key, Partner-Approval-Id, X-Request-Id, User-Agent,
  Accept, Content-Type, Content-Length, Transfer-Encoding, Host, Connection, in any letter case — refuses the call
  with a `*ReservedHeaderError` (`errors.Is(err, evvapartner.ErrReservedHeader)`) before anything is sent; nothing is
  dropped silently.
- **Every paged list has a generated pager**: `client.API.<Op>Pager(path…, params, opts…)` returns a `*Pager[T]` for
  each cursor-paged operation (`cursor` / `before` / `after` → `nextCursor` / `newer`, 20 of them) and each offset-paged
  one (`skip` + `take`, 6), chosen from the specification by the same rule in all four official SDKs. `params` sets the
  first request; the pager moves the cursor (or skip) itself and stops at the last page (`hasMore`, a null cursor,
  `total`, or a short page). `for fan, err := range client.API.ListFansPager(creatorID, nil).All(ctx) { … }`.
- **Null is never a zero value**: a nullable field — directly or through a nullable component such as
  `model.ContentReview`, `model.MessagePageConversation` or `model.MediaAskingPriceValue` — is a pointer in a response
  and a required request field, and `model.Nullable[T]` when optional in a request.
- An open union of the specification (e.g. `listConversations` answers the inbox or the chat view) is
  `json.RawMessage`; its variants are generated (`model.ConversationInboxPage`, …) for you to decode into (its pager
  decodes the page variant for you).
- `issueToken` / `revokeToken` belong to the token source; `FetchMediaAssetBytes` streams bytes.

**Message status.** `Message.Receipt` is `sent` | `delivered` | `read` (`ReceiptSent`, …; nil on the fan's own
messages) and `Message.Paid.Purchased` says whether a paid message sold; `MessageStatusWord(receipt, paid)` folds them
into one word (`purchased` wins). The `message.delivered` / `message.read` events carry the same words
(`ReceiptEventData.Receipt()`), `ppv.purchased` the purchase.

**Buyers** are pseudonyms: `Conversation.Counterpart.BuyerRef`, `Message.SenderBuyerRef`,
`ConversationContext.BuyerRef`, `BuyerInterestSummary.BuyerRef` and `Event.BuyerRef()` are this application's pairwise
`buyer_…` reference — stable across tokens, reconnects and replays, different for every other application and creator,
never a platform id.

**Authorship.** The server decides who sent a message; your application declares how it was written.
`SendMessageInput.Authorship` defaults to `AI_AUTOMATED` (needs `write:messages:automated`); a live operator of your
CRM sends `HUMAN_AUTHORED` or `AI_DRAFTED_HUMAN_SENT` with `OperatorRef` (your opaque operator id, 1–64 printable
characters; needs `write:messages:operator`) — `client.Messages.SendAsOperator(ctx, creatorID, conversationID,
operatorRef, text)`. Queuing a mass message (`QueueMassMessageInput`), each bulk item, and the automation and ice-breaker rules
(`Automations.Put`, `PutIceBreaker`) declare it the same way. The SDK refuses a
mismatched declaration before sending; the buyer never sees any of it.

**Media uploads.** `client.Media.Upload` streams the file and hashes nothing twice: below the deployment's part size it
is one PUT to storage; at or above it the upload switches to multipart automatically — part URLs signed in batches,
one part in memory at a time (so a failed part is retried even from a single-pass reader), the session aborted on any
failure. The storage requests never carry your bearer token. `UploadInput.SinglePart` turns multipart off.

## Authentication

| Method | Config | Notes |
|---|---|---|
| `client_secret_basic` (default with a secret) | `ClientSecret` | RFC 6749 section 2.3.1 Basic header |
| `client_secret_post` | `ClientSecret`, `AuthMethod: AuthClientSecretPost` | secret in the form body |
| `private_key_jwt` (default with a key) | `PrivateKey`, `KeyID` | **recommended**: no shared secret leaves your system |

`private_key_jwt` signs a fresh assertion per token request: RS256 (RSA ≥ 2048) or ES256 (P-256), `iss = sub =
client_id`, `aud` = the token endpoint URL, `exp` ≤ 5 minutes, a random single-use `jti`, header `kid`. Any
`crypto.Signer` works, so the key can stay in a KMS or HSM. To create an ES256 key pair:

```sh
openssl ecparam -name prime256v1 -genkey -noout | openssl pkcs8 -topk8 -nocrypt -out evva-app.key   # keep secret
openssl ec -in evva-app.key -pubout -out evva-app.pub                                                # register this
```

Tokens are cached and shared, renewed one minute before they expire (one request however many goroutines need a
token), and renewed once more if the API answers 401. Token values are opaque and never parsed. `Config`, `Secret` and
`Token` redact themselves in `fmt` and `log/slog`; the SDK logs neither secrets nor tokens.

## Errors, retries and idempotency

Every API error is an `*evvapartner.APIError` (status, `Code`, `Message`, `Details`, `RequestID`, `RetryAfter`)
wrapped in a typed error — use `errors.As`:

| Type | When |
|---|---|
| `*AuthError` | 401, or the token endpoint refused the credentials |
| `*PermissionError` | 403 — scope, grant, consent or policy |
| `*NotFoundError` | 404 (also for resources the application may not see) |
| `*ValidationError` | 400 / 422 |
| `*ConflictError` | 409 — any state conflict; typed: `*LeaseHeldError` (`RetryAfter`), `*StaleFencingTokenError`, `*ConversationAdvancedError`, `*AutomationPausedError` (`RetryAfter`; never retried); `ContactRefusal(err)` reads the reason of a `BUYER_NOT_CONTACTABLE` |
| `*IdempotencyConflictError` | 409 `IDEMPOTENCY_KEY_REUSED` / `IDEMPOTENCY_IN_PROGRESS` (also a `*ConflictError`) |
| `*CursorExpiredError` | 410 `CURSOR_EXPIRED` — the feed checkpoint is older than retention |
| `*RateLimitedError` | 429, with `RetryAfter`; `Level()` names the send limit that refused a `TOO_MANY_MESSAGES` (`conversation`, `sender`, `creator`, `application`, `agency`, `platform`) — a temporary excess, never a block; `IsColdContactLimit(err)` for `COLD_CONTACT_LIMIT_REACHED` |
| `*ServerError` | 5xx |
| `*NetworkError` | no HTTP response (DNS, connect, TLS, reset, timeout) |
| `*ApprovalRequiredError` | 202 `APPROVAL_REQUIRED`: nothing was done — a person must approve; `ApprovalID`, `Status`, `Reason`, `ExpiresAt` (24 h by default); re-send the same call with `WithApprovalID(err.ApprovalID)`. Never retried, never a success; a consumed approval never authorises again |

Quote `RequestID` when contacting support: every call sends one `X-Request-Id` (a UUID, or yours via
`WithRequestID`), reused by its retries.

**A mutation carries an `Idempotency-Key` exactly when the API declares the header for it** (77 operations: sends,
pay-per-view, mass messages, content, marketplace, AI actions, orders, bulk, every approval-gated operation, …;
`OperationInfo.IdempotencyKey`) — a random UUID v4 unless you pass `WithIdempotencyKey`. On 53 of them the key is
REQUIRED (`OperationInfo.IdempotencyKeyRequired`: approval-gated, AI and bulk writes — the API answers 400
`IDEMPOTENCY_KEY_REQUIRED` without one), and the SDK refuses `WithoutIdempotencyKey()` for them. Every other mutation is sent without one and attempted ONCE: a key
the server does not honour would only make a retry look safe. Calls are retried only when that is safe — reads, and
keyed mutations — on network errors, 408, 429, 5xx and `IDEMPOTENCY_IN_PROGRESS`, with exponential backoff and full
jitter, honouring `Retry-After` (up to `RetryPolicy.MaxRetryAfter`). `WithoutIdempotencyKey()` sends an optionally keyed
operation without its key (never retried). For retries across processes (a crash between sending and recording), derive the key
from your own id and store it first.

## Conversation leases

`client.Conversations.HoldLease(ctx, creatorID, conversationID, fn)` holds ONE conversation while your application
replies — TTL 60 s by default (`WithLeaseTTL`, 15–300 s), renewed at a third of its life, released when `fn` returns.
Hold as many leases at once as you serve conversations; there is no creator- or agency-wide lock.

**The fencing token is mandatory.** Under a live lease every application write into the conversation — a send, a paid
send, an AI-assisted reply, each bulk item, an edit, a retraction, a reaction and a pin or unpin — must carry the lease's CURRENT fencing token; the API refuses a write
without it, even from the holder. The SDK attaches it for you:

```go
err := client.Conversations.HoldLease(ctx, creatorID, conversationID, func(ctx context.Context, lease *evvapartner.HeldLease) error {
	_, err := lease.Send(ctx, evvapartner.SendMessageInput{Body: "On it!", ExpectedLastMessageID: lastSeen})
	return err // client.Messages.Send(ctx, creatorID, conversationID, …) inside fn attaches the token as well
})
if evvapartner.IsLeaseRefusal(err) {
	// a person has the conversation (held, paused, taken over) or the lease is gone: do not loop into it
}
```

- `HeldLease.Send`, `SendText`, `SendPaid`, `SendAIFanReply`, `Edit`, `Retract`, `React`, `Pin` and `Unpin` always
  carry the current token;
  `client.Messages.Send`, `client.Messages.SendAIFanReply`, `client.PaidMessages.Send`, `client.Messages.Edit`,
  `client.Messages.Retract` (as `?fencingToken=`) and every `client.Bulk.SendMessages` item fill an empty
  `FencingToken` from the lease this client holds on that conversation. A token you set yourself is sent as given.
- A bulk batch with an item on a hold THIS client lost is refused as a whole, before anything is sent; the server's
  own refusals come back per item — `BulkItemResult.TypedErr()` types each one (`*LeaseHeldError`, …).
- When the lease is LOST — a renewal or a write under it was refused `409 STALE_FENCING_TOKEN` or `LEASE_HELD`,
  `ObserveLeaseEvent` saw its `lease.lost` (route your events through it), or it lapsed — `fn`'s context is cancelled
  with a `*LeaseLostError` cause, nothing is released, and every further write under it is refused locally with that
  `*LeaseLostError` (`HeldLease.Lost()`): the SDK never falls back to a token-less write. Any other refusal keeps the
  hold — `409 AUTOMATION_PAUSED` comes back as `*AutomationPausedError` with its `RetryAfter`, and the lease lives on.
- Fencing tokens are opaque: the SDK compares them for equality only, never by size. With two live holds on one
  conversation, the most recently acquired one supplies the token.
- A person always wins. A person's reply pauses automation (`*AutomationPausedError`, 5 minutes by default, 1–60
  minutes per agency); after a staff member steps in, applications are held off the conversation and edits are
  refused while staff holds the lease (`LEASE_HELD`; the AI surface answers 422 `CONVERSATION_HELD`).
  `IsLeaseRefusal(err)` is true for all of these refusals; none is retried.
- `AcquireLease` is attempted once (no `Idempotency-Key`); `RenewLease` / `ReleaseLease` are idempotent by token but
  attempted once (`HoldLease` renews again at its next tick); `GetLease` reads the lease, the automation pause and a
  pending handoff; `Handoff(…, HandoffInput{Reason: "buyer_requested_human", FencingToken: &t})` passes the conversation
  to a person (`Reason` is a machine code; free text is refused).

## Buyer interest and first contact

`client.BuyerInterest` shows which buyers showed interest in a creator — a signed-in buyer opening the creator's
profile, following or unfollowing, liking a post or a comment under it, saving a post, commenting — and lets the
application open a first conversation with one of them. It needs `read:buyer_interest`
(`evvapartner.BuyerInterestScope`), which is never part of a creator's default consent; opening a conversation also
needs `write:messages`.

```go
opts := &evvapartner.BuyerInterestListOptions{Since: "2026-12-15", Signal: evvapartner.BuyerInterestSignalContentLiked}
for buyer, err := range client.BuyerInterest.List(creatorID, opts).All(ctx) {
	if err != nil {
		return err
	}
	if buyer.BuyerRef == nil || buyer.ConversationID != nil || !buyer.Contact.Eligible {
		continue // already talking, or Contact.Reason says why not
	}
	opened, err := client.BuyerInterest.OpenConversation(ctx, creatorID, *buyer.BuyerRef)
	if reason, refused := evvapartner.ContactRefusal(err); refused {
		log.Printf("not contactable: %s", reason) // NO_RECENT_INTEREST, ACTIVITY_SHARING_OFF, BLOCKED, MUTED, …
		continue
	}
	if err != nil {
		return err // evvapartner.IsColdContactLimit(err): a daily first-contact limit; try again after RetryAfter
	}
	if _, err := client.Messages.SendText(ctx, creatorID, opened.ConversationID, "Thanks for the like!"); err != nil {
		return err
	}
}
```

- `List` walks one summary per buyer, newest interest first: per signal a count and the last instant, whether the buyer
  follows or subscribes, the creator's conversation with them, and `Contact` — whether `OpenConversation` would be
  accepted now. The window starts `Since` (an RFC 3339 instant or a `YYYY-MM-DD` date, at most 30 days back; 7 days by
  default); `Signal` keeps only that signal. A page can be short or even empty while more follow: the pager keeps
  reading until `nextCursor` is null. `Get` reads one buyer, with one entry per UTC day and signal.
- `OpenConversation` sends nothing; it opens the conversation (or returns the existing one with `Opened` and
  `ColdContact` false, using no limit) for an ordinary send. Each new first contact counts against a daily limit per
  creator and per agency. It takes no `Idempotency-Key`, so the SDK sends it once; calling it again returns the same
  conversation.
- The same interest arrives as the `buyer.interest` event: `BuyerInterestEventData` (`Signal`, `ContentID`, `BuyerRef`,
  `Sandbox`). Its `OccurredAt` and `PublishedAt` — like every instant of the reads — are rounded down to the start of the
  UTC hour. A buyer who turned off sharing their activity with creators is never reported. Ignore a signal you do not
  know: new ones can be added within v1.
- In the sandbox, `client.BuyerInterest.Simulate(ctx, creatorID, evvapartner.SimulateInterestInput{Signal: …,
  ContentID: …})` makes a synthetic fan show interest (`data.sandbox: true`).

## Events

| | Latency | Durability | Use |
|---|---|---|---|
| `RealtimeClient` | lowest | none beyond a ~60 s resume window | alone only when you can afford gaps |
| `FeedConsumer` | polling | at-least-once from a checkpoint (7-day retention) | batch / simple bots |
| `EventStream` | realtime | at-least-once (the feed fills every gap) | **recommended** |
| `WebhookVerifier` | push | at-least-once, retried by the platform | HTTP-only integrations |

The application channel is `partner:application:<applicationId>`, where the application id is a CUID or UUID
(`App.Me().ID`) — not the OAuth `client_id`.

All of them deliver the same envelope (`Event`: `EventID`, `Type`, `CreatorID`, `ConversationID`, `Cursor`, `Data`,
…). `EventID` is opaque and identical on the feed, realtime and webhooks: it is THE dedupe key. There is no global
sequence number. The durable Event Feed delivers in a deterministic order — the same on every read and replay —;
webhooks may arrive out of order, so a receiver that needs strict order reads the feed. `OccurredAt` is informational:
never order by it alone. The SDK knows all 47 event types with
typed data (`Event.TypedData()`); a new type is delivered as `map[string]any`, never refused. The five money events
(`ppv.purchased`, `ppv.refunded`, `tip.received`, `order.paid`, `order.refunded`) reach only a token that holds both the
event's domain scope and `read:revenue`, on every channel; `buyer.interest` only a token that holds
`read:buyer_interest`.

### At-least-once delivery

Every transport delivers **at least once**. The SDK records an event as handled — the `DedupStore` mark, the feed
checkpoint, the realtime acknowledgement, the webhook's `204` — only **after your handler returned nil**. If the
process stops between your handler's effects and that mark, the event is delivered again. So:

- make the handler idempotent: key your own writes on `Event.EventID`, and derive the `Idempotency-Key` of any send
  from it (`WithIdempotencyKey("reply-"+eventID)`), so a redelivery cannot act twice;
- better still, write the dedup mark in the same database transaction as your handler's own effects (implement
  `DedupStore` on your database, see [Production](#production));
- a handler error means "deliver again": the consumers retry it with backoff (`MaxHandlerAttempts`, then `OnPoison`).

### Graceful shutdown

Cancel the context on SIGTERM (`signal.NotifyContext`). `FeedConsumer`, `RealtimeClient` and `EventStream` then stop
taking new events, let the in-flight handler finish (up to `ShutdownGrace`, 30 s by default), save its checkpoint and
dedup mark, close the realtime connection cleanly, and `Run` returns nil. An event whose handler did not finish within
the grace period is not marked and is delivered again after the restart. For webhooks, stop your `http.Server` with
`Shutdown` so in-flight deliveries complete; an unanswered delivery is retried by the platform. Give your orchestrator a
termination grace period longer than `ShutdownGrace`. Optionally call `ClientCredentialsTokenSource.Revoke` at exit.

### Realtime

`RealtimeClient` speaks the platform's frame protocol on `wss://` at the API host's `/realtime` — no query string, no
Origin, no cookie; the token rides the `hello` frame. It subscribes to the application channel, acknowledges an event
only after your handler returned, pings when the line is quiet, reconnects with full-jitter backoff and a resume
token, renews the token before reconnecting (after `UNAUTHENTICATED`/4401 — or WebTransport session code 3, also when
the close carries no text reason — it retries exactly once with a fresh token, then gives up; 4400, 4406 and 4413 are
never retried), and reports every possible loss (`RESUME_REJECTED`, a refused resume of a channel without a cursor, a
skipped sequence number, a restarted stream, a failing handler, `SUBSCRIPTION_REVOKED`) as a `Gap` to `OnGap`.

**Sequence numbers.** A realtime delivery carries `Event.Channel` and `Event.Seq`: the channel it arrived on and its
sequence number there — dense and increasing on a connection, so a jump means events were skipped. The SDK detects it
and reports a `Gap`; you can check it yourself the same way (compare `Seq` with the last one you handled per channel).
`Seq` restarts with every connection: to resume elsewhere use `Event.Cursor`, which every transport carries.

Every resume names, per channel, the `seq` AND the feed cursor of the last event handled: the server replays the
application channel from the durable journal after that cursor and continues at `seq + 1` whatever the resume token's
fate — so a reconnect needs no feed catch-up (only `RESUME_REJECTED` does). An HTTP status at the upgrade (`503` +
`Retry-After` while the realtime tier is at capacity) is `*UpgradeRefusedError`: always retried, never an
authentication failure — the reconnect waits at least `Retry-After` plus jitter.

**EventStream** pairs realtime with the feed: a catch-up from the checkpoint at start, after every gap and every
`ReconcileInterval`, with realtime deliveries held during a catch-up so events are handled in feed order and once. If
realtime is unavailable it keeps going on the feed alone.

### Polling (fallback only)

The durable feed, realtime and webhooks are the preferred signal; poll only a status that has no event, so that many
applications do not load the API with constant requests: `evvapartner.WaitFor(ctx, fetch, until,
evvapartner.PollOptions{})` — full-jitter exponential backoff (1 s · 2^(n−1), ceiling 30 s, floor 500 ms — never a
tight loop), a total ceiling (`MaxWait`, 10 min → `ErrPollTimeout` with the last value), a 429/503 waits at least its
`Retry-After` and asks again, cancelled with `ctx`. Typed wrappers for the statuses without an event:
`client.Media.WaitForMediaAsset` (ready | failed | quarantined), `client.API.WaitForAiStudioImage`,
`WaitForAiWorkflowRun`, `WaitForAiAutomationRun`, `WaitForAiFanReplySuggestion` (AI jobs), and
`client.Content.WaitForPublished` (scheduled posts).

### Webhooks

Webhooks follow [Standard Webhooks](https://www.standardwebhooks.com): `webhook-id`, `webhook-timestamp`,
`webhook-signature: v1,<base64 HMAC-SHA256>`, `whsec_` secrets, 5-minute tolerance. Verify the raw body; pass both
secrets while rotating.

```go
store, _ := evvapartner.OpenFileDedupStore("./state/dedup.log") // PERSISTENT: a retry after a restart is still a duplicate
verifier, _ := evvapartner.NewWebhookVerifier([]string{os.Getenv("EVVA_WEBHOOK_SECRET")},
	evvapartner.WithWebhookDedup(store, 0)) // the SAME durable DedupStore your FeedConsumer uses
http.Handle("/webhooks/evva", verifier.Handler(handle)) // 204 handled/duplicate · 401 · 400 · 500 retry me
// or, in any framework: res := verifier.Handle(ctx, r.Header, rawBody, handle); answer res.Status
```

`WithWebhookClock(func() time.Time)` replays a recorded delivery (the shared test vectors, a captured request) at its
own time; the default is `time.Now`. Use `WithWebhookTolerance` for real clock skew, never a fixed clock.

Delivery semantics, the same in all four official SDKs:

- **Rotation.** During a rotation's overlap EVVA signs with the active AND the retired secret (newest first):
  configure both and either verifies; drop the old one when the overlap ends.
- **`EventID` is the dedup key.** `webhook-id` = the envelope's `eventId`, stable across retries and manual replays and
  equal to the id the durable feed and realtime carry; `Parse` refuses a body whose `eventId` differs
  (`ErrWebhookInvalidPayload`). `Handle` writes the dedup mark after your handler succeeded, answers a repeat `204`,
  and runs two simultaneous deliveries of one event one after the other. Across processes the store decides — use a
  shared one.
- **At-least-once, with retries.** A delivery not answered 2xx is retried up to 12 times within 24 hours with
  exponential backoff and full jitter, a `Retry-After` on your 429/503 honoured within safe bounds; then it is
  dead-lettered and agency staff can replay it. 429, 5xx, timeouts and connection failures are retried; any other
  status is permanent. So a failing handler answers `500`, a duplicate `204`.
- **One endpoint, every creator.** An endpoint receives the events of all creators the application is granted, each
  naming its `CreatorID` — no endpoint, connection or worker per creator.
- **Order is not guaranteed.** Deliveries are concurrent and a retry can arrive after a later event. Deduplicate on
  `EventID`; where strict order matters read the Event Feed, whose order is deterministic. Never order by `OccurredAt`
  alone.
- **Endpoints are the agency's.** Applications receive; agency staff create, rotate and replay webhook endpoints in the
  Partner Hub. The retired application-side registration answers `410 WEBHOOKS_MOVED` → `*WebhooksMovedError`.

## Production

- **Secrets.** Load credentials from a secret manager or the environment, never from the repository or a container
  image. Prefer `private_key_jwt` with a KMS/HSM-backed `crypto.Signer`. Rotate secrets and keys without downtime:
  register the new key before removing the old one; pass both webhook secrets during a rotation.
- **Clock.** Run NTP. Assertions are valid for at most 5 minutes from your clock, and webhook timestamps are checked
  within ±5 minutes.
- **Durable state.** `NewMemoryCheckpointStore` and `NewMemoryDedupStore` are **not durable** — tests only. For one
  instance with a persistent disk use `FileCheckpointStore` + `FileDedupStore`. For anything else implement the two
  small interfaces on your database, for example PostgreSQL:

  ```sql
  CREATE TABLE evva_checkpoint (consumer_id text PRIMARY KEY, cursor text NOT NULL, saved_at timestamptz NOT NULL);
  CREATE TABLE evva_seen_event (event_id text PRIMARY KEY, expires_at timestamptz NOT NULL);
  -- Save:  INSERT INTO evva_checkpoint VALUES ($1, $2, now())
  --        ON CONFLICT (consumer_id) DO UPDATE SET cursor = EXCLUDED.cursor, saved_at = now();
  -- Seen:  SELECT 1 FROM evva_seen_event WHERE event_id = $1 AND expires_at > now();
  -- Mark:  INSERT INTO evva_seen_event VALUES ($1, now() + $2) ON CONFLICT (event_id) DO UPDATE SET expires_at = EXCLUDED.expires_at;
  ```

  Best of all, write the dedup mark in the same transaction as your handler's own effects.
- **Several instances.** Exactly one consumer may run per `ConsumerID`. Elect it (e.g. `pg_try_advisory_lock`) and
  keep the others on standby, or use the server-side consumer group (`client.Events.GetCheckpoint` /
  `CommitCheckpoint`: a partition lease and a commit under its fencing token). Any instance can still call the REST
  API.
- **Shutdown.** See [Graceful shutdown](#graceful-shutdown).
- **Network.** Outbound HTTPS and WSS to the API host; UDP/443 only if you opt into WebTransport.
- **Observability.** Pass a `*slog.Logger` in `Config.Logger`; observe `RealtimeConfig.OnStateChange` and
  `EventStream.RealtimeErr`; alert on `*HandlerError` and on `OnPoison`.

## Contract

The operation table is [`contract_gen.go`](contract_gen.go), generated from the public Partner API OpenAPI document
(version 1.5.0) published at https://developers.evvahub.com: one entry per operation — its method, path, scopes,
approval scope and Idempotency-Key policy — and the query parameters and body fields each request may carry. Every
operation the public document lists is `SERVED` (open to applications, some after a person's approval): **262
operations**, and the SDK sends nothing the document does not declare (its test suite checks every request).
[`contract-manifest.json`](contract-manifest.json) is written from the same table and the
AsyncAPI document (47 events, 11 frame types, the application channel); `parity_test.go` pins it to
`ContractManifest()`, computed from the Go code. `ApplicationScopes` lists the scope vocabulary: `read:revenue` is
separate from `read:analytics`; every `money:*`, `delete:*` and `write:orders:fulfilment` scope, and
`read:buyer_interest`, is off by default.

## Four SDKs, one behaviour

EVVA publishes four official Partner SDKs — TypeScript, Python, Go and PHP — and they are functionally equal. Each
ships a `contract-manifest.json`, and the four manifests are checked against the OpenAPI and AsyncAPI documents and
against each other before a release.

| Area | The same in all four SDKs |
|---|---|
| Operations | exactly the manifest's list — every operation of the public specification (262, `SERVED`); one method per `operationId`; nothing the specification lacks is sent |
| Auth | `client_secret_basic` (default), `client_secret_post`, `private_key_jwt` RS256/ES256 (`aud` = token endpoint, `exp` ≤ 5 min, random `jti`, `kid`); cached token, proactive single-flight renewal, one re-authentication on 401; RFC 7009 revoke, retried like a token request |
| HTTP retries | only GET/HEAD/OPTIONS and mutations that declare `Idempotency-Key` (generated per call); every other mutation once; 408, 429, 500, 502, 503, 504, 409 `IDEMPOTENCY_IN_PROGRESS`; 4 attempts |
| Backoff | full jitter `random · min(20 s, 250 ms · 2^(n-1))`; `Retry-After` is a floor plus a full jitter over 250 ms; a `Retry-After` above 60 s surfaces the error |
| Approvals | `202 APPROVAL_REQUIRED` is an error carrying `approvalId`, never a success, never retried; re-send with `Partner-Approval-Id` under the same `Idempotency-Key`; approval scope `operation` or `fields`; a required key is never left out |
| Errors | 400/422 validation · 401 auth · 403 permission · 404 not found · 409 conflict / idempotency / `LEASE_HELD` / `STALE_FENCING_TOKEN` / `CONVERSATION_ADVANCED` / `AUTOMATION_PAUSED` / `BUYER_NOT_CONTACTABLE` with `details.reason` (never retried) · 410 cursor expired / webhooks moved · 429 rate limited · 5xx server · network |
| Bulk | `{items: [{creatorId, conversationId, body, attachments?, authorship?}]}` ≤ 100 under ONE batch `Idempotency-Key` (item `i` = base64url(SHA-256("evva.bulk.messages.v1:" + key + ":" + i)), `BulkItemIdempotencyKey`); `207 {items: [{index, status, message?, error?}]}`; a retried batch replays what was sent |
| Versioning | every response carries `API-Version: v1`; `Deprecation` / `Sunset` are surfaced once per operation as a warning |
| Polling | `waitFor` / `wait_for` / `WaitFor`: full jitter `random · min(30 s, 1 s · 2^(n−1))`, floor 500 ms, total ceiling 10 min, 429/503 wait ≥ `Retry-After`, cancellable; feed/realtime/webhooks preferred |
| Leases | per conversation, many at once; TTL 60 s (15–300); renewal at ⅓ of the granted life; the current fencing token on every write under a lease (send, paid send, AI-assisted reply, bulk item, edit, retract, reaction, pin, unpin), attached by the SDK, never a token-less fallback; tokens compared for equality only; server refusals typed per bulk item; acquire, renew and release attempted once; lost on a 409 renewal, on a write refused `STALE_FENCING_TOKEN` / `LEASE_HELD`, on `lease.lost` or on lapse — then not released; handoff `{reason?, fencingToken?}` |
| Uploads | multipart automatically at or above the part size, through the upload-session operations; abort on failure |
| Realtime | `hello {credential, principal: "application", resume}`; ack after the handler; the channel sequence number on every delivery; reconnect with full jitter `random · min(30 s, 500 ms · 2^n)` from the first reconnect; one jittered retry with a fresh token after 4401; 4400/4406/4413 fatal; refused or unvouched resume, `RESUME_REJECTED`, gap, restart → resync from the feed; `SUBSCRIPTION_REVOKED` → resync at once + one paced re-subscribe (1 s … 30 s) → restored or denied; every channel denied → stop with `SUBSCRIPTION_DENIED` (the event stream continues on the feed); resume cursors carry the feed cursor; an upgrade `503` is retried after `Retry-After`, never an auth failure |
| Events | all 47 event types with typed data; `eventId` the opaque dedupe key, no global sequence; feed `{items, nextCursor, hasMore}` in deterministic order; consumer-group lease and commit under its fencing token; at-least-once with the dedup mark written after the handler |
| Message status | `receipt` sent/delivered/read and `paid.purchased` in every typed model |
| Authorship | `authorship` declared per send (default `AI_AUTOMATED`); `HUMAN_AUTHORED` / `AI_DRAFTED_HUMAN_SENT` with `operatorRef` (`write:messages:operator`) |
| 429 | `TOO_MANY_MESSAGES` exposes `details.level` |
| Webhooks | Standard Webhooks v1 incl. rotation overlap; `webhook-id` = `eventId` enforced; dedup on `eventId` through the feed's `DedupStore`; answers 204/401/400/500 — every verdict pinned by the shared test vectors in [`testdata/webhook-vectors.json`](testdata/webhook-vectors.json) |
| Scopes | the same scope vocabulary; creators keyed by `creatorId` |

Names follow each language's idiom (e.g. `ValidationError` / `BadRequestError`, `markRead` / `mark_read` / `MarkRead`);
behaviour does not.

## Development

```sh
gofmt -l . && go vet ./... && go test -race ./...          # the SDK
(cd evvawt && go vet ./... && go test -race ./...)          # the WebTransport module
(cd examples && go vet ./... && go test -race ./...)        # the examples
govulncheck ./...                                           # golang.org/x/vuln/cmd/govulncheck
```

## Supported Go versions

Minimum Go 1.26 (`go 1.26` in the `go.mod` of the SDK and `evvawt`); supported **1.26 and 1.27**, recommended
**1.27**. Go 1.25 is not supported: it left upstream support when Go 1.27 shipped. A version is listed only after the
full suite passed on its latest patch release with a clean vulnerability audit:

| Go | Test suite (gofmt, vet, `go test -race`; SDK, `evvawt`, examples) | `govulncheck` (SDK, `evvawt`) | Status |
|---|---|---|---|
| **1.27.5** | passed | no vulnerabilities | **supported, recommended** |
| **1.26.12** | passed | no vulnerabilities | **supported** |

## Versioning

The SDK follows [Semantic Versioning](https://semver.org). While the version is 0.y.z a breaking change bumps the
MINOR version and is listed in [`CHANGELOG.md`](CHANGELOG.md) under `Changed` or `Removed` with the migration; a PATCH
release never breaks. The SDK version is independent of the Partner API version it sends (`API-Version`).

## Security

Report vulnerabilities as described in [`SECURITY.md`](SECURITY.md).

## License

Apache License 2.0 — see [`LICENSE`](LICENSE) and [`NOTICE`](NOTICE).
