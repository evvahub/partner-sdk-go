# Changelog

All notable changes to the EVVA Partner SDK for Go are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and this project adheres to
[Semantic Versioning](https://semver.org/spec/v2.0.0.html). While the version is 0.y.z, a breaking change bumps the
MINOR version.

## [Unreleased]

## [0.2.1] - 2026-12-28

Listings whose images wait for review. Built from OpenAPI 1.6.0 and AsyncAPI 1.6.0 of the EVVA Partner API `v1`. Additive: nothing was removed
or changed, and 0.2.0 keeps working.

### Added

- `model.MarketplaceListingMediaReview`, `model.MarketplaceListingReviewedImage` and `model.MarketplaceListingPendingReview`, and four optional
  fields of `model.MarketplaceListing`: `HiddenFromBuyers`, `Unavailable`, `PendingReview` and `MediaReview`.
  They say which images buyers do not see yet, which were not approved and why, and whether buyers see the listing at all.

The API now refuses some calls it used to accept. They reach you like any 409, with the code in the error:

- `MEDIA_IN_REVIEW`: a file that waits for review, now also in a message, a welcome message, an automation and an edit of a mass message.
  Send it again once it is approved.
- `UNDER_REVIEW`, `CONTENT_DELETE_HELD` and `MEDIA_DELETE_HELD`: a post, a listing or a file that can't be changed right now. Do not retry
  automatically.

See [what changed](https://developers.evvahub.com/changelog).

## [0.2.0] - 2026-12-22

Buyer interest and first contact. It targets Partner API version 1.5.0 and events version 1.6.0 (`API-Version: v1`).
Additive: no existing symbol changed.

### Added

- `client.BuyerInterest` (`BuyerInterestService`, scope `read:buyer_interest`, exported as `BuyerInterestScope`; never
  part of a creator's default consent): which buyers showed interest in a creator — profile views, follows and
  unfollows, likes of posts and comments, saves, comments.
  - `List(creatorID, *BuyerInterestListOptions) *Pager[BuyerInterestSummary]` walks one summary per buyer, newest
    interest first, with the window (`Since`), a `Signal` filter and the page size (`Limit`), following `nextCursor`
    until it is null — short and empty pages included.
  - `Get(ctx, creatorID, buyerRef, *model.GetBuyerInterestParams) (*BuyerInterestDetail, error)` reads one buyer with
    one entry per UTC day and signal.
  - `OpenConversation(ctx, creatorID, buyerRef, ...RequestOption) (*BuyerConversationOpened, error)` opens the
    creator's first conversation with an interested buyer (also needs `write:messages`), or returns the existing one.
    It takes no `Idempotency-Key`: sent once, never retried.
  - `Simulate(ctx, creatorID, SimulateInterestInput, ...RequestOption) (*model.SandboxSimulation, error)` makes a
    synthetic fan show interest in a sandbox creator.
- Generated `client.API` methods `ListBuyerInterest`, `ListBuyerInterestPager`, `GetBuyerInterest`,
  `OpenBuyerConversation` and `SimulateSandboxInterest`, with their `model` types (`BuyerInterestSummary`,
  `BuyerInterestDetail`, `BuyerInterestDay`, `BuyerInterestPage`, `BuyerInterestContact`, `BuyerInterestSignalCount`,
  `BuyerConversationOpened`, the `BuyerInterestSignal` and `BuyerContactRefusal` words, `ListBuyerInterestParams`,
  `GetBuyerInterestParams`); `SandboxSimulateRequest` gains `Signal` and `ContentID`. 262 operations in all.
- The `buyer.interest` event (`EventBuyerInterest`) with typed data `BuyerInterestEventData` (`Signal`, `ContentID`,
  `BuyerRef`, `Sandbox`): 47 event types in all. Its `occurredAt` and `publishedAt` are rounded down to the start of the
  UTC hour.
- `BuyerInterestSignal` and `BuyerContactRefusal` with their values (`BuyerInterestSignalProfileViewed`, …,
  `BuyerContactRefusalNoRecentInterest`, …) and the aliases `BuyerInterestSummary`, `BuyerInterestDetail`,
  `BuyerInterestDay`, `BuyerConversationOpened` in the root package.
- The refusals of a first contact: `ContactRefusal(err) (BuyerContactRefusal, bool)` reads the typed `details.reason`
  of a 409 `BUYER_NOT_CONTACTABLE` (a `*ConflictError`), and `IsColdContactLimit(err)` recognises a 429
  `COLD_CONTACT_LIMIT_REACHED` (a `*RateLimitedError` with `RetryAfter`). Error codes `CodeBuyerNotContactable`,
  `CodeColdContactLimitReached` and `CodeContentNotFound`.
- `read:buyer_interest` in `ApplicationScopes`.
- `subscriber.*` events, and `comment.*` events of a comment a fan wrote, now name their buyer (`BuyerRef`) even
  without a conversation with the creator; the documentation of `SubscriberEventData` and `CommentEventData` says so.
- `go.evvahub.com/partner/evvawt` 0.2.0 requires `go.evvahub.com/partner` 0.2.0.

### Security

- `go.evvahub.com/partner/evvawt` requires `golang.org/x/net` v0.64.0 (and `golang.org/x/crypto` v0.60.0), which fixes
  GO-2026-7051 (excessive CPU in IDNA processing), reachable from `Transport.Dial`.
- Build with Go 1.26.12 or 1.27.5 or later: those patch releases fix the standard-library vulnerabilities reachable
  from the SDK's HTTP client (GO-2026-7049, GO-2026-7051 and GO-2026-7052 in `net/http`; on 1.27 also GO-2026-7038 in
  `encoding/json`).

## [0.1.1] - 2026-12-04

Signed builds. No API or behaviour change.

### Added

- Releases are built, tested and published by the release workflow of this repository on GitHub Actions, from the
  version tag, without a long-lived registry token: the GitHub release holds the source archive and the CycloneDX SBOMs
  of both modules, each with a GitHub build-provenance attestation; the Go checksum database records every version as
  before. SECURITY.md shows how to verify them.
- `go.evvahub.com/partner/evvawt` 0.1.1 requires `go.evvahub.com/partner` 0.1.1.

## [0.1.0] - 2026-12-04

The first public version of the SDK. It targets Partner API version 1.4.0 (`API-Version: v1`).

### Added

- Module `go.evvahub.com/partner` (package `evvapartner`) with the generated model package
  `go.evvahub.com/partner/model`, and the optional WebTransport transport `go.evvahub.com/partner/evvawt` as a separate
  module.
- `client.API`: one typed method for every operation the public Partner API specification opens to applications (258),
  generated from it, with request, response and query types in `model`; `Operations()` describes each operation
  (scopes, approval scope and fields, whether an Idempotency-Key is required). The SDK sends nothing the specification
  does not declare.
- Authentication with `client_secret_basic`, `client_secret_post` and `private_key_jwt` (RS256 / ES256, any
  `crypto.Signer`); cached tokens with single-flight renewal, one re-authentication on 401, RFC 7009 revocation.
- Request loop: `X-Request-Id` on every call, `Idempotency-Key` on exactly the operations that declare it, retries of
  safe calls only, with full-jitter backoff honouring `Retry-After`; typed errors (`AuthError`, `PermissionError`,
  `NotFoundError`, `ValidationError`, `ConflictError` and its lease and idempotency variants, `CursorExpiredError`,
  `RateLimitedError` with `Level()`, `ServerError`, `NetworkError`, `ApprovalRequiredError`).
- Operations that need a person's approval answer `*ApprovalRequiredError`; re-send with `WithApprovalID` under the
  same Idempotency-Key. An operation that requires a key never goes out without one. Approval and OAuth error codes are
  named constants.
- Services: accounts, conversations, messages (authorship declaration, operator sends, conditional sends, edits,
  retractions),
  pay-per-view messages and quotes, mass messages, automations, bulk sends under one batch key, media (streamed upload,
  fetch grants, downloads), content and the events feed.
- `Media.Upload` sends a large file as a multipart upload automatically, through the upload-session operations, and
  aborts the session on any failure; `UploadInput.SinglePart` turns it off.
- Conversation leases: `HoldLease` with automatic renewal, loss detection through renewals and `lease.lost` events,
  release on return, and handoff to a person. Every write into a conversation under a lease — send, paid send,
  AI-assisted reply, bulk item, edit, retraction — carries the lease's current fencing token: `HeldLease.Send`,
  `SendText`, `SendPaid`, `SendAIFanReply`, `Edit` and `Retract`, and the client's message and bulk services inside a
  hold, attach it automatically; a lost hold refuses locally (`*LeaseLostError`), never writing without a token.
  `IsLeaseRefusal` groups the coordination refusals; `BulkItemResult.TypedErr` types the server's per-item refusals.
- Events: all 46 event types with typed data (`Event.TypedData()`), pairwise `buyerRef` pseudonyms, `EventID` as the
  opaque dedupe key (no global sequence; the Event Feed's order is deterministic, webhooks may arrive out of order), and
  four ways to
  receive them — `RealtimeClient`, `FeedConsumer`, `EventStream` (realtime with the durable feed filling every gap) and
  `WebhookVerifier` (Standard Webhooks, rotation overlap, `eventId` dedup).
- Realtime deliveries expose `Event.Channel` and `Event.Seq`, the channel sequence number, so integrations can detect
  gaps themselves; the SDK reports them as a `Gap`.
- At-least-once delivery with the dedup mark and checkpoint written after the handler, and graceful shutdown on context
  cancellation (`ShutdownGrace`); file-based and in-memory checkpoint and dedup stores.
- Server-side consumer groups: `Events.GetCheckpoint` and `CommitCheckpoint` under the partition lease's fencing token.
- Polling helpers with full-jitter backoff for statuses that have no event: `WaitFor`, `Media.WaitForMediaAsset`, the
  AI job waiters and `Content.WaitForPublished`.
- `contract-manifest.json`, the machine-readable contract shared by the four official SDKs, pinned by the test suite.
- Examples: connect, receive, send-text, send-media, send-ppv, lease-handoff, replay, webhook-nethttp, webhook-gin,
  smoke.
- Supported Go versions: 1.26 and 1.27 (recommended), each tested with the full suite and a clean `govulncheck`
  audit on Go 1.26.11 and 1.27.4.

### Changed

Before the first release, so that the four official SDKs agree on parameters, types, errors and behaviour. Nothing was
published, so breaking changes carry no deprecation period.

- **Breaking:** a field whose type is a NULLABLE component is a pointer (or `model.Nullable[T]` when optional in a
  request), like any other nullable field: `review` (`*model.ContentReview`) on the content results of createContent,
  getContent, updateContent, listContent and scheduleContent; `conversation` (`*model.MessagePageConversation`) on
  getMessageWindow, listMessages and listMessagesAfter; `askingPrice` (`*model.MediaAskingPriceValue`) on getMediaAsset
  and setMediaAssetAskingPrice, whose request `price` is `model.Nullable[model.MediaAskingPriceValue]`. A null is no
  longer read as a zero struct.
- **Added:** `client.API.<Op>Pager` for every cursor-paged (19) and offset-paged (6) list operation, generated from the
  specification by the rule the four SDKs share.
- **Added:** `HeldLease.React`, `Pin` and `Unpin` attach the lease's current token (toggleMessageReaction, pinMessage,
  unpinMessage). A lease write refused `409 STALE_FENCING_TOKEN` or `LEASE_HELD` — through `HeldLease` or a client
  service that attached the hold's token, bulk items included — marks the hold lost: later writes are refused locally
  with its `*LeaseLostError` and no release is sent for it.
- **Changed:** fencing tokens are opaque: with two live holds on one conversation the most recently acquired one
  supplies the token; tokens are never ordered.
- **Added:** `WithWebhookClock`, the public clock option of `WebhookVerifier` (it replaces the unexported test seam), so
  recorded deliveries and the shared webhook vectors replay; the default stays `time.Now`.
- **Breaking:** `WithHeader` naming a reserved header (`ReservedHeaders()`: Authorization, Idempotency-Key,
  Partner-Approval-Id, X-Request-Id, User-Agent, Accept, Content-Type, Content-Length, Transfer-Encoding, Host,
  Connection; any letter case) refuses the call with `*ReservedHeaderError` (`ErrReservedHeader`) before anything is
  sent, instead of dropping the header silently.
- **Changed:** a lease renewal refused with anything but `409 STALE_FENCING_TOKEN` or `LEASE_HELD` (for example
  `AUTOMATION_PAUSED`) no longer ends the hold; it renews again at the next tick until the lease lapses. A write
  answered `*AutomationPausedError` keeps the hold too.
- The generator finds the realtime application channel by its address, its channel id or its
  `x-fern-sdk-group-name`, whichever the AsyncAPI document uses.

[Unreleased]: https://github.com/evvahub/partner-sdk-go/compare/v0.2.0...HEAD
[0.2.0]: https://github.com/evvahub/partner-sdk-go/compare/v0.1.1...v0.2.0
[0.1.1]: https://github.com/evvahub/partner-sdk-go/compare/v0.1.0...v0.1.1
[0.1.0]: https://github.com/evvahub/partner-sdk-go/releases/tag/v0.1.0
