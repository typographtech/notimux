# Security policy

## Reporting a vulnerability

Please use GitHub's private vulnerability reporting (this repository's
**Security → Report a vulnerability** tab). Do not open public issues for
suspected vulnerabilities. Include reproduction steps and the version or
commit you tested against.

## Scope

notimux, and — while it exists — the minimal fork of
`modelcontextprotocol/go-sdk` that notimux carries (see [FORK.md](FORK.md)).

## Security model (summary)

The load-bearing properties; full detail lives in [ROADMAP.md](ROADMAP.md):

- **Inbound webhooks:** HMAC verified per source before anything is stored;
  dedup on `(stream, event_id)`; raw-body size caps; unguessable stream IDs;
  per-IP and per-stream rate limits. Each ingest adapter owns its own
  sender-authentication and abuse model (ROADMAP §8).
- **Accounts:** bearer tokens are CSPRNG-generated, stored hashed
  (SHA-256), compared in constant time; registration can be gated with an
  invite code.
- **Webhook-out delivery:** `https`-only callbacks; Standard Webhooks HMAC
  signatures with client-supplied per-subscription secrets; a verification
  handshake before delivery activates; SSRF countermeasures at delivery time
  (IP validation against special-purpose ranges, no redirects).
- **Event payloads are untrusted data throughout** (per the MCP Events
  spec): they are never parsed by the core, never rendered or executed
  server-side, and consumers treat them as tool-result-grade input.
- **The core is content-blind by design** (ROADMAP §2), which keeps the
  blast radius of any payload-borne attack small: notimux stores bytes and
  relays them; interpretation happens in consumers.

## Deployment notes

Public instances should terminate TLS in front of notimux (caddy/nginx) and
should not expose the embedded NATS port. Self-hosted instances on private
networks can run plain HTTP to their reverse proxy, but webhook-out delivery
requires `https` callbacks regardless.
