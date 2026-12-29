#!/usr/bin/env bash
# Runs the official SEP-3415 conformance scenarios against a throwaway
# notimux. The server is built from the working tree; state lives in a
# temp dir; nothing touches the dev instance.
#
# Prerequisites and the VPN caveat live in CONTRIBUTING.md ("Conformance
# suite"). In short: node, curl, python3, cloudflared on PATH, and a
# CONFORMANCE_DIR checkout of the events conformance suite with
# `npm run build` done (modelcontextprotocol/conformance#521, branch
# feat/events-conformance-suite).
#
# The script starts a cloudflared quick tunnel itself for the
# events-webhook-delivery grade: notimux refuses loopback callbacks by
# design, so the suite's receiver needs a public https address. The
# tunnel is not declared ready until a request through the public URL
# is answered locally. events-webhook has no callback-base variable at
# all: its callbacks default to conformance.invalid (deliberately), and
# its EVENTS_RECEIVER_CA_DIR alternative is a loopback receiver, which
# the SSRF guard refuses unless the server also exposes the suite's
# events_conformance_allow_callback_origin fixture. See the run records
# in docs/conformance/ for the full accounting.
set -euo pipefail

: "${CONFORMANCE_DIR:?set CONFORMANCE_DIR to the built conformance suite checkout}"
command -v node >/dev/null || { echo "node is required" >&2; exit 2; }

PORT=8098
PROXY=9099
WORK=$(mktemp -d /tmp/notimux-conf.XXXXXX)
trap 'kill $SEED_PID $PROXY_PID $PROBE_PID $TUNNEL_PID $SERVER_PID 2>/dev/null || true; rm -rf "$WORK"' EXIT
SEED_PID=
PROXY_PID=
PROBE_PID=
TUNNEL_PID=
SERVER_PID=

CLOUDFLARED_BIN=$(command -v cloudflared || true)
[ -n "$CLOUDFLARED_BIN" ] || CLOUDFLARED_BIN=$(ls /usr/bin/cloudflared /usr/local/bin/cloudflared 2>/dev/null | head -1 || true)

# start_tunnel prints the public https URL of a cloudflared quick
# tunnel aimed at the port the suite's receiver binds, and exports
# EVENTS_WEBHOOK_CALLBACK_BASE and EVENTS_RECEIVER_PORT for the suite.
# The URL is printed before the name exists in DNS, and a lookup made
# in that window is cached as NXDOMAIN for 60 seconds — so the name is
# not resolved through the system resolver until Cloudflare's own DNS
# (over 443, off any negative cache) has published it. Readiness is the
# round trip through the public URL: the probe listener must answer.
# A missing cloudflared leaves the webhook rows untestable; a tunnel
# that never becomes ready is a failed run, not a quiet undergrade.
start_tunnel() {
    local receiver_port tunnel_log url host doh published resolved probe_ok
    receiver_port=$(python3 - <<'EOF'
import socket
s = socket.socket()
s.bind(("127.0.0.1", 0))
print(s.getsockname()[1])
s.close()
EOF
)
    tunnel_log="$WORK/cloudflared.log"
    python3 - "$receiver_port" >"$WORK/probe.log" 2>&1 <<'EOF' &
import http.server
import sys


class Probe(http.server.BaseHTTPRequestHandler):
    def do_GET(self):
        body = b"ok"
        self.send_response(200)
        self.send_header("content-type", "text/plain")
        self.send_header("content-length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, *args):
        pass


http.server.HTTPServer(("127.0.0.1", int(sys.argv[1])), Probe).serve_forever()
EOF
    PROBE_PID=$!
    "$CLOUDFLARED_BIN" tunnel --url "http://127.0.0.1:$receiver_port" \
        >"$tunnel_log" 2>&1 &
    TUNNEL_PID=$!
    for _ in $(seq 1 60); do
        kill -0 "$TUNNEL_PID" 2>/dev/null || break
        url=$(grep -om1 -E 'https://([a-z0-9-]+\.)+trycloudflare\.com' "$tunnel_log" || true)
        [ -n "$url" ] && break
        sleep 0.5
    done
    if [ -z "${url:-}" ]; then
        echo "cloudflared never reported a trycloudflare URL; see $tunnel_log" >&2
        exit 1
    fi
    host=${url#https://}

    # Wait for Cloudflare to publish the name. Query over 443
    # (DNS-over-HTTPS), never the system resolver — resolving before
    # the record exists poisons the resolver's negative cache for a
    # full minute.
    published=0
    for _ in $(seq 1 90); do
        doh=$(curl -s --noproxy '*' --max-time 5 \
            "https://cloudflare-dns.com/dns-query?name=$host&type=A" \
            -H 'accept: application/dns-json' || true)
        if [ -n "$doh" ] && printf '%s' "$doh" | grep -q '"Status":0' \
            && printf '%s' "$doh" | grep -q '"Answer"'; then
            published=1
            break
        fi
        sleep 1
    done
    if [ "$published" != 1 ]; then
        kill "$PROBE_PID" 2>/dev/null || true
        wait "$PROBE_PID" 2>/dev/null || true
        echo "tunnel name $host never appeared in Cloudflare DNS; see $tunnel_log" >&2
        exit 1
    fi

    # The system resolver has not been asked about this name yet — the
    # name is fresh, and nothing resolves it before the record exists —
    # so there is no negative cache to flush.
    resolved=0
    for _ in $(seq 1 30); do
        if [ -n "$(getent ahosts "$host" || true)" ]; then
            resolved=1
            break
        fi
        sleep 1
    done
    if [ "$resolved" != 1 ]; then
        kill "$PROBE_PID" 2>/dev/null || true
        wait "$PROBE_PID" 2>/dev/null || true
        echo "the system resolver never returned an address for $host; see $tunnel_log" >&2
        exit 1
    fi
    probe_ok=0
    for _ in $(seq 1 15); do
        if [ "$(curl -s -o /dev/null -w '%{http_code}' --noproxy '*' --max-time 8 "$url/tunnel-ready" || true)" = "200" ]; then
            probe_ok=1
            break
        fi
        sleep 1
    done
    kill "$PROBE_PID" 2>/dev/null || true
    wait "$PROBE_PID" 2>/dev/null || true
    if [ "$probe_ok" != 1 ]; then
        echo "tunnel $url never answered a probe within the timeout; see $tunnel_log" >&2
        exit 1
    fi
    export EVENTS_WEBHOOK_CALLBACK_BASE="$url"
    export EVENTS_RECEIVER_PORT="$receiver_port"
    echo "tunnel ready: $url -> 127.0.0.1:$receiver_port"
}

# wait_healthy fails the run when the server never answers — a dead
# throwaway is a failed run, not a quiet continue (#23's fold: the old
# loop treated a dead server as success).
wait_healthy() {
    for _ in $(seq 1 50); do
        curl -sf "http://127.0.0.1:$PORT/healthz" >/dev/null && return 0
        sleep 0.1
    done
    echo "notimux on :$PORT never answered /healthz" >&2
    exit 1
}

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
wait_healthy

echo "== registering account + github stream"
eval "$("$WORK/conformance" setup -base "http://127.0.0.1:$PORT")"

echo "== restarting notimux with the runner account as the operator (#23)"
# subscribe_as mints only for operator accounts. The server had to
# exist before setup could register one, so it restarts here — same
# binary, same db, so the account and stream survive — with the
# harness's own throwaway account as the only operator. A real server
# still requires an explicit id at boot. Only after the old process is
# dead (WAL released for the same --db), and the run fails unless the
# new one answers /healthz.
kill "$SERVER_PID"
wait "$SERVER_PID" 2>/dev/null || true
NOTIMUX_CONFORMANCE_CONTROLS=true NOTIMUX_CONFORMANCE_OPERATORS="$AGENT_ID" \
"$WORK/notimux" serve --addr "127.0.0.1:$PORT" --db "$WORK/conf.db" --jsdir "$WORK/js" \
    --base-url "http://127.0.0.1:$PORT" >/dev/null 2>&1 &
SERVER_PID=$!
wait_healthy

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
if [ -n "$CLOUDFLARED_BIN" ]; then
    echo
    echo "== starting cloudflared quick tunnel for the webhook receiver"
    start_tunnel
else
    echo "cloudflared not found: webhook delivery rows will report untestable" >&2
fi
run_scenario events-webhook-delivery --timeout 180000

echo
echo "== conformance run complete"
