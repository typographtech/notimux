package mcp

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/jsonrpc"
	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/typograph/notimux/internal/store"
)

// callToolText invokes a tool and returns its first text content — the
// surface the SEP-3415 fixture controls contract over.
func callToolText(t *testing.T, cs *mcp.ClientSession, name string, args map[string]any) string {
	t.Helper()
	res, err := cs.CallTool(context.Background(), &mcp.CallToolParams{Name: name, Arguments: args})
	if err != nil {
		t.Fatalf("%s: %v", name, err)
	}
	if res.IsError {
		t.Fatalf("%s returned a tool error: %+v", name, res.Content)
	}
	for _, c := range res.Content {
		if tc, ok := c.(*mcp.TextContent); ok {
			return tc.Text
		}
	}
	t.Fatalf("%s returned no text content: %+v", name, res.Content)
	return ""
}

// TestPushStreamConcurrencyCap pins the per-principal cap (ROADMAP §7)
// to the spec's shape: three concurrent streams on one type stay open
// (the MUST the suite probes beside the quota), the next is refused
// with -32025 naming the limit, and a released slot is reusable.
func TestPushStreamConcurrencyCap(t *testing.T) {
	ctx := context.Background()
	ts, st, log, _ := newTestStack(t, Options{AdvertiseEvents: true, MaxPushStreams: 3})

	_, streamID, token := streamWithSource(t, st, "github")
	c := newPushSSEClient(t, ts.URL, token)
	appendEnvelope(t, log, streamID, "evt_cap", time.Now())
	// A short heartbeat grant keeps dead-connection detection (the
	// write that fails when the client is gone) inside the test's
	// lifetime instead of the 30s default.
	params := streamParams("github.webhook", streamID, "", 1000)

	// Three stay open — the spec's MUST.
	r1 := c.stream(ctx, params)
	r2 := c.stream(ctx, params)
	r3 := c.stream(ctx, params)
	t.Cleanup(func() {
		_ = r1.Body.Close()
		_ = r2.Body.Close()
		_ = r3.Body.Close()
	})

	// The fourth is refused before the SSE opens, with -32025 and the
	// limit named in data. (Both routing headers, as any real client
	// and the suite's harness send them; the answer rides the wire's
	// SSE framing, like every POST response on 2026-07-28.)
	resp := c.post(map[string]any{
		"jsonrpc": "2.0",
		"id":      99,
		"method":  eventsMethodStream,
		"params":  params,
	}, "Mcp-Name", "github.webhook", "Mcp-Method", eventsMethodStream)
	body := new(strings.Builder)
	_, _ = io.Copy(body, resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("refusal status = %d, body: %s", resp.StatusCode, body)
	}
	var payload string
	for _, line := range strings.Split(body.String(), "\n") {
		if d, ok := strings.CutPrefix(line, "data: "); ok {
			payload = d
		}
	}
	if payload == "" {
		t.Fatalf("refusal carried no SSE data frame: %s", body)
	}
	var env struct {
		Error *jsonrpc.Error `json:"error"`
	}
	if err := json.Unmarshal([]byte(payload), &env); err != nil || env.Error == nil {
		t.Fatalf("refusal was not a JSON-RPC error: %s", payload)
	}
	if env.Error.Code != -32025 || env.Error.Message != "ResourceExhausted" {
		t.Fatalf("refusal = %+v, want -32025 ResourceExhausted", env.Error)
	}
	if !strings.Contains(string(env.Error.Data), `"streams"`) {
		t.Fatalf("refusal data = %s, want the limit named", env.Error.Data)
	}

	// A released slot is reusable: close one stream, then open again.
	_ = r1.Body.Close()
	deadline := time.Now().Add(5 * time.Second)
	for {
		retry := c.stream(ctx, params)
		if retry.StatusCode == http.StatusOK && strings.HasPrefix(retry.Header.Get("Content-Type"), "text/event-stream") {
			_ = retry.Body.Close()
			break
		}
		// A refusal here is the JSON-RPC -32025 body (slot not yet
		// released); read it out and retry.
		_, _ = io.Copy(io.Discard, retry.Body)
		_ = retry.Body.Close()
		if time.Now().After(deadline) {
			t.Fatal("released slot was not reusable within the deadline")
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// TestConformanceProfileControls pins the fixture profile: present and
// faithful when enabled, absent when not. The tools are conformance
// plumbing (NOTIMUX_CONFORMANCE_CONTROLS, never production), and the
// suite reads each as TEXT over tools/call.
func TestConformanceProfileControls(t *testing.T) {
	ctx := context.Background()
	ts, st, _, _ := newTestStack(t, Options{ConformanceControls: true, MaxPushStreams: 5})
	cs, _ := registerAndConnect(ctx, t, ts, st, "conformance-a")

	names := map[string]bool{}
	res, err := cs.ListTools(ctx, nil)
	if err != nil {
		t.Fatalf("list tools: %v", err)
	}
	for _, tool := range res.Tools {
		names[tool.Name] = true
	}
	for _, want := range []string{"events_conformance_quota", "events_conformance_subscribe_as", "events_conformance_subscription_exists"} {
		if !names[want] {
			t.Fatalf("fixture tool %q missing", want)
		}
	}

	// quota: read-only, JSON text in the suite's exact shape — and the
	// reported type is webhook.received, not the probe type.
	quota := callToolText(t, cs, "events_conformance_quota", nil)
	var parsed struct {
		Name string `json:"name"`
		Max  int64  `json:"max"`
	}
	if err := json.Unmarshal([]byte(quota), &parsed); err != nil || parsed.Name != "webhook.received" || parsed.Max != 5 {
		t.Fatalf("quota text = %q (err %v), want the suite's {\"name\",\"max\"} shape over webhook.received", quota, err)
	}

	// subscribe_as: a synthetic second tenant's subscription, answered
	// as the bare id; the row is deliberately lapsed (inert).
	other := map[string]any{"principal": "conformance-tenant-b", "name": "github.webhook", "url": "https://cb.example.com/cross"}
	id := callToolText(t, cs, "events_conformance_subscribe_as", other)
	if !strings.HasPrefix(id, "sub_") || strings.ContainsAny(id, "{}\"") {
		t.Fatalf("subscribe_as answered %q, want the bare id text", id)
	}
	// The id is a function of the principal: this run's own account
	// derives a different one — the cross-tenant key property.
	fixture, err := st.AccountByName(context.Background(), "conformance-fixture:conformance-tenant-b")
	if err != nil {
		t.Fatalf("fixture account: %v", err)
	}
	mine := subscriptionID("conformance-a", "https://cb.example.com/cross", "github.webhook", "{}")
	if id == mine || subscriptionID(fixture.ID, "https://cb.example.com/cross", "github.webhook", "{}") != id {
		t.Fatal("the synthetic tenant's id is not distinct and stable")
	}

	// subscription_exists: the suite compares the text to "true".
	if got := callToolText(t, cs, "events_conformance_subscription_exists", other); got != "true" {
		t.Fatalf("subscription_exists = %q, want \"true\"", got)
	}
	// A principal nobody subscribed reads false — and creates nothing
	// (resolve-only).
	if got := callToolText(t, cs, "events_conformance_subscription_exists", map[string]any{"principal": "nobody", "name": "github.webhook", "url": "https://cb.example.com/other"}); got != "false" {
		t.Fatalf("subscription_exists for an unknown key = %q, want \"false\"", got)
	}
	if _, err := st.AccountByName(context.Background(), "conformance-fixture:nobody"); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("exists created an account for an unknown principal: %v", err)
	}

	// The synthetic row is inert: lapsed, so the engine suspends
	// rather than delivers. (One hour past, well inside the grace.)
	row, err := st.GetWebhookSubscriptionByKey(ctx, fixture.ID, "https://cb.example.com/cross", "github.webhook", "{}")
	if err != nil {
		t.Fatalf("synthetic row: %v", err)
	}
	if row.ExpiresAt.After(time.Now()) {
		t.Fatalf("synthetic row is not lapsed: %v", row.ExpiresAt)
	}
	// Well-formed fixture: a spec-valid secret.
	if !strings.HasPrefix(row.Secret, "whsec_") {
		t.Fatalf("fixture secret malformed: %q", row.Secret[:8])
	}
	_ = base64.StdEncoding
	_ = fmt.Sprint

	// And absent when the profile is off: the default stack serves no
	// fixture tools.
	plainTS, plainST, _, _ := newTestStack(t, Options{})
	plain, _ := registerAndConnect(ctx, t, plainTS, plainST, "plain")
	plainRes, err := plain.ListTools(ctx, nil)
	if err != nil {
		t.Fatalf("plain list tools: %v", err)
	}
	for _, tool := range plainRes.Tools {
		if strings.HasPrefix(tool.Name, "events_conformance_") {
			t.Fatalf("fixture tool %q registered without the profile", tool.Name)
		}
	}
}
