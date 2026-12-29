# Contributing to notimux

Thanks for helping. notimux is early — the highest-value contributions map to
the current milestone in [ROADMAP.md](ROADMAP.md). This file covers setup,
workflow, and the rules that reviews enforce.

## Setup

Go 1.27+. The Makefile is authoritative:

```sh
make build      # build ./cmd/notimux into ./notimux
make test       # go test ./...
make ci         # fmt-check + vet + test  (what CI runs)
```

## Conformance suite

`scripts/conformance/run.sh` runs the official SEP-3415 scenarios
against a throwaway notimux built from the working tree. Nothing it
does touches a dev instance; state lives in a temp dir.

```sh
CONFORMANCE_DIR=<suite checkout> scripts/conformance/run.sh
```

The suite is [conformance#521][521], branch `feat/events-conformance-suite`
— check it out and run `npm install && npm run build` first (`dist/index.js`
must exist).

[521]: https://github.com/modelcontextprotocol/conformance/pull/521

Dependencies: Go, node, curl, python3, and `cloudflared` on `PATH`.
Without `cloudflared`, discovery/poll/push still grade and the webhook
rows say why they were not graded.

**VPN caveat.** `cloudflared` must reach Cloudflare's tunnel edge on
UDP and TCP port 7844. Some VPN configurations block that even while
ordinary HTTPS works. The script does not detect or work around a VPN;
if a run reports that the tunnel name never appeared or never answered
a probe, run it in whatever way your setup allows cloudflared's edge
traffic through.

**Known suite limit.** `events-webhook` has no callback-base variable
the way `events-webhook-delivery` does: its callbacks deliberately
default to `conformance.invalid`, and its `EVENTS_RECEIVER_CA_DIR`
alternative runs the receiver on loopback — which a server enforcing
the SSRF rules refuses unless it also exposes the suite's
`events_conformance_allow_callback_origin` fixture. notimux does not, so
those subscribe rows stay untestable; see the run records in
[docs/conformance/](docs/conformance/) and
[conformance#664](https://github.com/modelcontextprotocol/conformance/issues/664)
for the full accounting.

Run records — scores and failure taxonomy — live in
[docs/conformance/](docs/conformance/).

## The rules that matter

The architecture lives or dies by a small set of invariants, recorded in the
ROADMAP. PRs are reviewed against them. If a change genuinely needs to break
one, open an issue or discussion first, and amend the ROADMAP as part of the
change — the documents and the code must not drift.

- **Envelope rules** (ROADMAP §2): the core never parses `Blob`; `Meta` is
  recorded, never interpreted; `EventID` is the only adapter prerogative;
  envelope evolution is additive only.
- **Three-carve rules** (ROADMAP §3): a new ingestion method is one ingest
  adapter; a new consumption method is one consumer package; neither touches
  the other side or the core; each side owns its own state.
- **Credentials follow their adapter** (ROADMAP §7–8): the core owns only
  account identity; ingest adapters own sender authentication; consumers own
  delivery credentials. No layer reads another layer's credentials.

## Workflow

- Branch from `main`; keep PRs focused; `make ci` green before you open one.
- Commit messages: a one-line summary, a body only when non-obvious.
- Style: `gofmt` (CI checks), standard Go conventions, prefer the stdlib.
  New module dependencies are deliberate decisions — call them out in the PR
  description.

## The go-sdk fork

notimux carries a small, deliberately minimal fork of
`modelcontextprotocol/go-sdk` (see [FORK.md](FORK.md)). Do not expand its
scope without updating FORK.md's charter and removal criteria. If you are
touching `internal/consumers/mcp`, know which capabilities come from the
official SDK and which from the fork.

## Security

Report vulnerabilities privately — see [SECURITY.md](SECURITY.md). Please do
not open public issues for suspected vulnerabilities.

## AI-assisted contributions

Disclose in one line in the PR description, and be able to explain the change
and its reasoning yourself in review.
