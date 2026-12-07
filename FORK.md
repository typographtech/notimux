# The go-sdk fork

## Status

**Live since M5** — `typographtech/go-sdk`, branch `notimux/v1.9.0-notify`
(two commits over the pinned v1.9.0 tag: the primitive, then a doc
pointer to go-sdk#745), tagged `v1.9.0-notimux.1`, wired into notimux
via the `replace` directive. The sections below are the contract the
fork must keep satisfying; drift is measured against them.

## Why (and why so small)

notimux implements the MCP Events extension
(`io.modelcontextprotocol/events`, Beta, protocol revision `2026-07-28`) on
the official Go SDK.

- `events/list`, `events/poll`, `events/subscribe`, `events/unsubscribe` run
  on the **unpatched** official SDK via `AddReceivingCustomMethod` — no fork
  needed.
- `events/stream` (push) additionally requires a server handler to emit
  custom notifications (`notifications/events/active|event|heartbeat|error|
  terminated`) on the in-flight request's SSE stream. The SDK's internal
  routing machinery for this exists (ctx-bound request-ID → stream mapping)
  but is not exported.

So the fork provides **plumbing only — one primitive, zero protocol
opinions**. Every Events-specific behavior stays in notimux's
`internal/consumers/mcp`, written against the spec text. The client-visible
wire bytes are determined by the spec, not by this fork.

## Scope — the delta

A minimal, reviewable delta on top of a **pinned upstream release tag**
(not `main`, to minimize rebase churn). History is **append-only — no
force-pushes, ever**: each published change is a new commit and a new
tag, and notimux's replace directive points at the tag it wants. The
branch currently carries two commits, implemented as
`mcp/notifycustom.go` plus a one-line change to
`ServerSession.sendingMethodInfos`:

1. Notification method-infos for the five `notifications/events/*` methods
   (server-sending map extended; client-side handlers are drops, so an SDK
   client without its own receive support silently ignores them).
2. Two exported helpers, dispatched through the existing sending-handler
   chain, no transport changes:
   - `func (ss *ServerSession) Notify(ctx context.Context, method string, params Params) error`
     — with a handler's ctx, the notification lands on that request's
     response stream, exactly as the request's final response does.
   - `func RequestID(ctx context.Context) (jsonrpc.ID, bool)` — the
     in-flight request's JSON-RPC id, for `_meta.subscriptionId` stamping.
3. Tests: a Streamable HTTP wire test (the transport push actually rides)
   asserting mid-request notification frames and the final result frame,
   plus a `RequestID` unit test.

Nothing else. No Events engine code in the fork — the engine is ours, and
deliberately disposable (see ROADMAP §5).

## Mechanics

- Fork: `typographtech/go-sdk`, branch `notimux/v1.9.0-notify` off the
  v1.9.0 release commit, append-only history (no force-pushes; a new
  tag per published change).
- `go.mod`: `replace github.com/modelcontextprotocol/go-sdk => github.com/typographtech/go-sdk v1.9.0-notimux.1`.
- A weekly CI job (`scripts/fork-rebase-check.sh`, Mondays 07:00 UTC)
  cherry-picks the fork's full delta onto the latest upstream release
  tag and runs the fork's tests, so drift is a notification, not an
  incident. `FORK_BASE_TAG` in the script tracks the base release; bump
  it with each fork rebase.
- License: Apache-2.0 upstream — preserve headers, note the delta here.

## Upstream tracking — passively

- Tracked by [go-sdk#745](https://github.com/modelcontextprotocol/go-sdk/issues/745)
  ("Expose generic `SendNotification` on `ServerSession` for custom protocol
  extensions") — open since January 2026.
- **No proposal from us.** As of December 2026 the maintainers have already
  converged on a design (per-session, routed through the middleware chain,
  typed receive registration) with two PRs in flight (#844, send-side
  `SendNotification`; #898, `ServerSession.Notify`). Filing into a settled
  discussion would be noise — possibly friction, given the go-sdk's
  issue-first process and that both PRs already exist. The fork is a private
  interim measure; its exit is upstream-driven, not advocacy-driven. Nobody
  should later "helpfully" file a proposal on notimux's behalf.

## Exit criteria — both stages delete the `replace` directive

1. Upstream ships an equivalent primitive (likely #745-shaped, possibly as
   groundwork for their own events support) → drop the patch; migrate, which
   is confined to one file because notimux wraps emission behind an internal
   notifier interface.
2. Upstream ships a native `extensions/events` package (the skills
   precedent: TS reference lands first, Go follows) → adopt it, delete our
   engine, delete this fork.

The upstream primitive is already in motion — maintainers agreed on a
design and PRs #844/#898 are in flight — so the expected fork lifetime is
plausibly measured in releases rather than quarters. The engine is built
thin and conformance-gated so that deleting it is cheap.
