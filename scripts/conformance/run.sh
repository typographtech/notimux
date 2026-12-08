#!/usr/bin/env bash
# Runs the official SEP-3415 conformance scenarios against a throwaway
# notimux. The server is built from the working tree; state lives in a
# temp dir; nothing touches the dev instance.
#
# Prerequisites:
#   CONFORMANCE_DIR — a checkout of the events conformance suite with
#     `npm run build` done (dist/index.js present). The suites are open
#     for review: modelcontextprotocol/conformance#521, branch
#     panyam/feat/events-conformance-suite.
#   node on PATH.
#
# Local expectations (recorded, not hoped): discovery/poll/push grade
# fully through the adapter proxy; webhook scenarios' SSRF-refusal rows
# PASS (the guard refusing the harness's loopback callback is the
# conformant posture — proven in the M6 smoke), and the rows that need
# a server-reachable https callback report untestable naming that
# prerequisite, because a loopback-hosted notimux has no public
# callback to offer (delivery to 127.0.0.1 is blocked by design).
set -euo pipefail

: "${CONFORMANCE_DIR:?set CONFORMANCE_DIR to the built conformance suite checkout}"
command -v node >/dev/null || { echo "node is required" >&2; exit 2; }

PORT=8098
PROXY=9099
WORK=$(mktemp -d /tmp/notimux-conf.XXXXXX)
trap 'kill $SEED_PID $PROXY_PID $SERVER_PID 2>/dev/null || true; rm -rf "$WORK"' EXIT

echo "== building notimux + harness into $WORK"
go build -o "$WORK/notimux" ./cmd/notimux
go build -o "$WORK/conformance" ./scripts/conformance

echo "== starting throwaway notimux on :$PORT (conformance profile on)"
# The conformance profile registers the events_conformance_* fixture
# tools the suite probes for (quota, subscribe_as,
# subscription_exists) — test instances only, never production.
NOTIMUX_CONFORMANCE_CONTROLS=true \
"$WORK/notimux" serve --addr "127.0.0.1:$PORT" --db "$WORK/conf.db" --jsdir "$WORK/js" \
    --base-url "http://127.0.0.1:$PORT" >/dev/null 2>&1 &
SERVER_PID=$!

for _ in $(seq 1 50); do
    curl -sf "http://127.0.0.1:$PORT/healthz" >/dev/null && break
    sleep 0.1
done

echo "== registering account + github stream"
eval "$("$WORK/conformance" setup -base "http://127.0.0.1:$PORT")"

echo "== starting adapter proxy on :$PROXY (auth injected, catalog examples)"
"$WORK/conformance" proxy -upstream "http://127.0.0.1:$PORT" -addr "127.0.0.1:$PROXY" \
    -token "$TOKEN" -stream "$STREAM" 2>/dev/null &
PROXY_PID=$!

echo "== seeding a delayed burst (quiet through the early probes, live in the forward window)"
# Timing, per the scenario's flow: bootstrap and the maxAgeMs probes run
# in the first seconds and expect a QUIET stream (null cursor means
# start-from-now — zero events); the forward polls then wait up to 6s
# for a real occurrence. Seed after the early probes, inside the
# forward window.
(sleep 3; "$WORK/conformance" seed -base "http://127.0.0.1:$PORT" -stream "$STREAM" -secret "$SECRET" \
    -count 6 -interval 1s 2>/dev/null) &
SEED_PID=$!

run_scenario() {
    local name=$1
    shift
    echo
    echo "=== $name"
    # The runner exits nonzero when any check fails; the sweep must
    # still collect every scenario's tally.
    (cd "$CONFORMANCE_DIR" && node dist/index.js server \
        --url "http://127.0.0.1:$PROXY/mcp" --scenario "$name" "$@") \
        || echo "(scenario reported failures; continuing)"
}

run_scenario events-discovery
run_scenario events-poll
run_scenario events-push --timeout 60000
run_scenario events-webhook
run_scenario events-webhook-delivery --timeout 180000

echo
echo "== conformance run complete"
