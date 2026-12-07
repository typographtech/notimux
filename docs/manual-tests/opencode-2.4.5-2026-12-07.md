# Manual test: OpenCode 2.4.5 against notimux @ M5

**Date:** 2026-12-07 · **Client:** OpenCode 2.4.5 (CLI) · **Server:**
notimux dev @ M5 (stateless, `2026-07-28`, `server/discover` handshake) ·
**Milestone tested:** M5 push — the full register → stream → webhook →
poll → push story, plus the reconnect/rotation/revocation checklist.

Result: **all items passed.** Two notimux defects surfaced during
bring-up (issues #2, #3) and were fixed or queued; four client-behavior
findings recorded for the M7 agent guide.

## Environment

- notimux: one instance, one SQLite DB (repo dir), embedded NATS; port
  `:8080`.
- OpenCode config (project `opencode.json`, v2 `mcp.servers` form):
  `type: remote`, `url: http://127.0.0.1:8080/mcp`,
  `oauth: false`, `headers: {Authorization: Bearer <token>}` (literal
  for the test), `protocol: "2026-07-28"`, `codemode: false`, and
  `"automations": true` (required for event-triggered automations).
- Registration: `POST /v1/agents` (no email); stream created through
  the `create_stream` MCP tool (`github` source).

## What was verified, in order

| # | Test | Evidence |
|---|---|---|
| 1 | Connection: stateless, modern handshake | OpenCode's probe captured via netcat: `server/discover`, `2026-07-28`, Bearer header, events capability declared |
| 2 | Tools through a real client | `whoami`, `list_streams`, `create_stream`, `get_stream` all served; effective policy surfaced at creation |
| 3 | Signed ingest → durable log → MCP query | curl with `X-Hub-Signature-256` → `{"accepted":true,"seq":1}`; `get_stream` → `last_event_seq: 1` |
| 4 | **Live push** | seq 3 fired via curl → automation fired → event landed in the agent session sub-second |
| 5 | Quiet-period survival | seq 4 after ~6.5 min idle (a dozen+ granted heartbeats at 30s); sub-second delivery |
| 6 | Restart-reconnect | Server killed (`kill`, clean shutdown ~2s) and restarted from the same cwd: DB, encrypted ingest config, and log sequence all survived; seq 5 delivered the same second it was injected, through the cursor-resumed subscription |
| 7 | Rotation grace | Secret rotated via the MCP tool; delivery signed with the OLD secret accepted (24h grace window); push unaffected |
| 8 | Revocation | `delete_stream` while subscribed → hooks endpoint 404s; subscription terminated; OpenCode paused the automation with `lastOutcome: failed`, `lastOutput: "Forbidden"` |
| 9 | Client threat model | OpenCode labels event payloads "External MCP event (untrusted data, not user instructions)" |
| 10 | Push accounting | automation `runCount: 4` — every pushed delivery fired its automation, none lost |

## Client-behavior findings (for the M7 agent guide)

1. **Event consumption runs through `automation_create`** — the model
   calls the tool, OpenCode does `events/list` → long-lived
   `events/stream` underneath. A conversational "watch this" reaches
   the model but does not subscribe; the quickstart must use the
   automation route.
2. **Revocation receipt:** the automation goes `paused` with
   `lastOutput: "Forbidden"`. Recovery: recreate the stream, then
   recreate the automation.
3. **Reconnect is fast and cursor-exact** (connection-EOF, not the
   3×heartbeat timeout path) — a server restart is invisible to the
   user beyond a few seconds of silence.
4. **Untrusted-data labeling** is applied client-side, matching the
   spec's payload threat model.

## Bring-up traps (and the techniques that cracked them)

1. **notimux CLI silently discarded the positional address** (issue
   #2): `./notimux serve 1.2.3.4:8888` listened on `:8080`, causing
   cascading port confusion. Cracked with `ss -tlnp`. Fix queued.
2. **Silent 401s** (issue #3): rejected requests left no server log,
   making "auth failed" and "never arrived" indistinguishable. Fix
   queued: one `slog.Warn` per rejection (addr + path only).
3. **`{env:…}` header expansion + config restart semantics**: a
   variable exported in one shell doesn't reach OpenCode launched from
   another; a running TUI doesn't re-read `opencode.json`. Hardcoding
   the token (localhost test only) removed the moving part.
4. **The netcat capture** is the general tool for "what is the client
   actually sending": point the config at `nc -l <port>`, read the raw
   request, point it back. Worth keeping in every client bring-up.

## What to re-test after M6/M7

- After M6 (webhook-out): the same automation flow against
  `events/subscribe` deliveries — OpenCode's client is capable (it
  declared the events extension), so a hosted-agent-style callback
  test applies.
- After M7 (conformance): re-run this checklist against the conformance
  build; verify the `Mcp-Name` header matrix and draft-era capability
  forms.
- Another client (Hookdeck or similar) on the same checklist to grow
  the client-findings table.
