# Self-hosting notimux

One static binary (or one container): embedded NATS with JetStream,
SQLite metadata, everything else in-process. No external dependencies.

## Quickstart

```sh
# from source
go build -o notimux ./cmd/notimux
./notimux serve --addr 127.0.0.1:8080 --base-url https://hooks.example.com

# or with docker
docker compose -f deploy/compose.single.yml up -d
```

Then: register an agent, create a stream, paste the webhook URL +
secret into the provider's settings — see the
[agent guide](agents.md) for the full journey, or drive the same
steps over REST (`POST /v1/agents`, `POST /v1/streams`).

## Configuration (env / flags)

| Env | Flag | Default | Meaning |
| --- | --- | --- | --- |
| `NOTIMUX_ADDR` | `--addr` | `:8080` | HTTP listen address |
| `NOTIMUX_BASE_URL` | `--base-url` | `http://localhost:8080` | externally reachable base; webhook URLs are built from it |
| `NOTIMUX_DB` | `--db` | `notimux.db` | SQLite file |
| `NOTIMUX_SECRET_KEY` | — | — | base64 of 32 bytes; overrides the key file |
| `NOTIMUX_SECRET_KEY_FILE` | `--secret-key-file` | `<db>.key` | AES-256-GCM key for stored secrets (auto-generated, 0600) |
| `NOTIMUX_NATS_URL` | `--nats-url` | embedded | external NATS cluster URL; empty runs one in-process |
| `NOTIMUX_JSDIR` | `--jsdir` | `jetstream` | JetStream storage dir |
| `NOTIMUX_INVITE_CODE` | `--invite-code` | open | gates registration when set |
| `NOTIMUX_RETENTION_DAYS` / `_MAX_MB` | — | 7 / 256 | per-stream retention (age / size) |
| `NOTIMUX_JS_MAX_STORE_MB` | — | 2048 | total JetStream store ceiling |
| `NOTIMUX_MAX_BODY_BYTES` | — | 1 MiB | inbound webhook body cap |
| `NOTIMUX_MAX_STREAMS` | — | 20 | streams per account |
| `NOTIMUX_MAX_PUSH_STREAMS` | — | 64 | concurrent push streams per account per event type — a runaway guard, not a quota (floor 3) |
| `NOTIMUX_FEEDS_ENABLED` | `--feeds` | on | per-stream RSS feeds; false removes the surface entirely |
| `NOTIMUX_CONFORMANCE_CONTROLS` | `--conformance-controls` | off | fixture tools for the SEP-3415 conformance suite; test instances only |

## TLS

notimux speaks plain HTTP; terminate TLS in front (caddy, nginx,
traefik). Required for anything reachable off-host — bearer tokens,
webhook secrets, and feed URLs all ride the connection. Webhook-out
delivery requires `https` callbacks regardless of your own fronting.

## The key file — back it up with the database

Stored stream credentials (the HMAC secrets providers sign with) are
encrypted with the key file's AES-256-GCM key. **A database restored
without its key cannot decrypt them.** Back up the two together; the
container entrypoint pins both under `/data` for exactly this reason.

Known quirk (issue #7): `--db` does **not** re-point the key file —
its default path is derived from the env default DB name, not the
effective flag. The startup log shows the key *source* but not yet the
path (fix queued). Until then: pass `--secret-key-file` explicitly
whenever you pass `--db` somewhere unusual, and the container
entrypoint does it for you.

## Feeds (`/feeds/{stream_id}.rss`)

Per-stream RSS, metadata-only: items say *when* a delivery arrived
and what the transport recorded — never payload content. The
unguessable stream ID is the credential: **share the feed URL like a
password**. Revocation is `delete_stream` (a recreated stream gets a
new ID); there is deliberately no per-feed rotation in v0.1 (tracked
in issue #6 — comment there if you need it). Set
`NOTIMUX_FEEDS_ENABLED=false` to remove the surface entirely.

## Webhook-out notes

Callbacks must be `https` and reachable from the server. Two
deliberate postures:

- **Loopback and private addresses are refused** (IANA
  special-purpose ranges, NAT64 and IPv4-mapped included, validated
  at dial time on every delivery). An agent on the same box as
  notimux should use poll or push, not a localhost callback.
- **Proxy env vars are ignored** for deliveries: honoring
  `HTTP(S)_PROXY` would route the dial around the SSRF validation
  entirely. If you need an intercepting proxy, terminate it at the
  network layer and accept that deliveries to proxied destinations
  fail.

## Backups, restarts, scaling

- **Backup:** copy the SQLite file and the JetStream dir (and the key
  file). That is the whole state.
- **Restarts are boring by design:** SIGTERM exits 0 within the 5s
  graceful window (long-lived SSE streams are closed after it, never
  waited on — clients reconnect with cursor resume). Push clients
  reconnect automatically; pending webhook deliveries redeliver
  (at-least-once, broker-owned retry).
- **Scaling:** the self-host shape is one node. Multi-replica SaaS
  (external NATS + Postgres) is the deferred path in ROADMAP §9,
  behind its pre-SaaS checklist.
