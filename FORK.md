# The go-sdk fork

## Status

**Not yet created.** Planned for milestone M5. This charter is written first
so the fork's scope, lifecycle, and removal criteria are agreed before any
code exists. If you are reading this and the fork does exist, the sections
below are the contract it must keep satisfying.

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

## Scope — the whole fork

One squashed commit on top of a **pinned upstream release tag** (not
`main`, to minimize rebase churn):

1. Notification method-infos for the five `notifications/events/*` methods
   (mirroring how `notifications/message` is registered).
2. One exported helper — e.g.
   `func (ss *ServerSession) Notify(ctx context.Context, method string, params Params) error`
   — dispatched through the existing sending-handler chain. No transport
   changes: the handler's ctx already carries the in-flight request binding.
3. Tests: an `events/stream`-shaped custom method emitting notifications
   mid-request, asserted over the in-memory and Streamable HTTP transports.

Nothing else. No Events engine code in the fork — the engine is ours, and
deliberately disposable (see ROADMAP §5). `_meta.subscriptionId` stamping
needs no patch at all: `AddReceivingCustomRequestHandler` exposes the
request's JSON-RPC id.

## Mechanics

- Fork: `typograph/go-sdk`, branch from a release tag, single commit.
- `go.mod`: `replace github.com/modelcontextprotocol/go-sdk => github.com/typograph/go-sdk <pinned commit>`.
- A weekly CI job rebases the commit onto new upstream release tags and runs
  notimux's tests, so drift is a notification, not an incident.
- License: Apache-2.0 upstream — preserve headers, note the delta here.

## Upstream tracking and etiquette

- Tracked by [go-sdk#745](https://github.com/modelcontextprotocol/go-sdk/issues/745)
  ("Expose generic `SendNotification` on `ServerSession` for custom protocol
  extensions") — open since January 2026.
- Per the go-sdk's CONTRIBUTING: **no PR until a maintainer assigns the
  issue.** After M5 we file a field-report *proposal issue* for the generic
  primitive (scoped as "server handlers cannot emit custom notifications on
  the in-flight request's response stream", with MCP Events as the
  motivating use case — not "support Events", which is the maintainers' call
  to shape, likely as a future `extensions/events` package). The proposal is
  human-authored; PR only on assignment.

## Exit criteria — both stages delete the `replace` directive

1. Upstream ships an equivalent primitive (likely #745-shaped, possibly as
   groundwork for their own events support) → drop the patch; migrate, which
   is confined to one file because notimux wraps emission behind an internal
   notifier interface.
2. Upstream ships a native `extensions/events` package (the skills
   precedent: TS reference lands first, Go follows) → adopt it, delete our
   engine, delete this fork.

The expected fork lifetime is therefore months-to-quarters, not forever, and
the engine is built thin and conformance-gated so that deleting it is cheap.
