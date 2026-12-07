package mcp

import (
	"bufio"
	"context"
	"fmt"
	"net/http"
	"strings"
	"testing"
)

// The routing-header matrix (SEP-3415 "Routing Headers", the suite's
// mcp-name rows) and the subscriptions/listen acknowledgement — both
// graded by raw HTTP, so both are tested raw.

func TestRoutingHeaderGuard(t *testing.T) {
	ctx := context.Background()
	ts, st, _, _, _ := newWebhookStack(t, true)
	_, streamID, token := streamWithSource(t, st, "github")

	post := func(body string, headers map[string]string) (int, string) {
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, ts.URL+"/mcp", strings.NewReader(body))
		if err != nil {
			t.Fatalf("request: %v", err)
		}
		req.Header.Set("Authorization", "Bearer "+token)
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Accept", "application/json, text/event-stream")
		for k, v := range headers {
			req.Header.Set(k, v)
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatalf("do: %v", err)
		}
		defer resp.Body.Close()
		buf := new(strings.Builder)
		if _, err := bufio.NewReader(resp.Body).WriteTo(buf); err != nil && resp.StatusCode != http.StatusBadRequest {
			t.Fatalf("read: %v", err)
		}
		return resp.StatusCode, buf.String()
	}
	pollBody := fmt.Sprintf(`{"jsonrpc":"2.0","id":7,"method":"events/poll","params":{"name":"github.webhook","arguments":{"stream":%q}}}`, streamID)

	t.Run("matching header passes the guard", func(t *testing.T) {
		code, body := post(pollBody, map[string]string{"Mcp-Name": "github.webhook"})
		if code == http.StatusBadRequest {
			t.Fatalf("guard refused a matching header: %d %s", code, body)
		}
		if !strings.Contains(body, `"result"`) {
			t.Fatalf("poll behind the guard: %d %s", code, body)
		}
	})

	t.Run("missing header is 400 HeaderMismatch", func(t *testing.T) {
		code, body := post(pollBody, nil)
		if code != http.StatusBadRequest {
			t.Fatalf("code = %d, want 400", code)
		}
		if !strings.Contains(body, fmt.Sprintf(`"code":%d`, codeHeaderMismatch)) || !strings.Contains(body, "HeaderMismatch") {
			t.Fatalf("body = %s, want HeaderMismatch -32020", body)
		}
		// The request's id rides the error back.
		if !strings.Contains(body, `"id":7`) {
			t.Fatalf("error body lost the request id: %s", body)
		}
	})

	t.Run("mismatched header is 400 HeaderMismatch", func(t *testing.T) {
		code, body := post(pollBody, map[string]string{"Mcp-Name": "stripe.webhook"})
		if code != http.StatusBadRequest || !strings.Contains(body, fmt.Sprintf(`"code":%d`, codeHeaderMismatch)) {
			t.Fatalf("code = %d body = %s, want 400 HeaderMismatch", code, body)
		}
	})

	t.Run("events/list is exempt", func(t *testing.T) {
		code, body := post(`{"jsonrpc":"2.0","id":8,"method":"events/list","params":{}}`, nil)
		if code == http.StatusBadRequest {
			t.Fatalf("list without Mcp-Name refused: %d %s", code, body)
		}
	})

	t.Run("batch: one routed member without the header sinks the batch", func(t *testing.T) {
		batch := "[" + pollBody + `,{"jsonrpc":"2.0","id":9,"method":"events/list","params":{}}]`
		code, body := post(batch, nil)
		if code != http.StatusBadRequest || !strings.Contains(body, "HeaderMismatch") {
			t.Fatalf("code = %d body = %s", code, body)
		}
	})

	t.Run("no token still 401s first (auth is the outermost concern)", func(t *testing.T) {
		req, _ := http.NewRequestWithContext(ctx, http.MethodPost, ts.URL+"/mcp", strings.NewReader(pollBody))
		req.Header.Set("Content-Type", "application/json")
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatalf("do: %v", err)
		}
		defer resp.Body.Close()
		if resp.StatusCode != http.StatusUnauthorized {
			t.Fatalf("code = %d, want 401 before the routing rule", resp.StatusCode)
		}
	})
}

// TestSubscriptionsListenAcknowledges pins the discovery scenario's
// listen rows: the stream confirms with
// notifications/subscriptions/acknowledged, the honored filter OMITS
// eventsListChanged (listChanged is false forever here), and the
// correlation id rides _meta. The request carries the per-request
// _meta the 2026-07-28 wire requires (same as the push tests).
func TestSubscriptionsListenAcknowledges(t *testing.T) {
	ts, st, _, _, _ := newWebhookStack(t, true)
	_, _, token := streamWithSource(t, st, "github")

	c := newPushSSEClient(t, ts.URL, token)
	resp := c.post(map[string]any{
		"jsonrpc": "2.0",
		"id":      11,
		"method":  subscriptionsListenMethod,
		"params": map[string]any{
			"notifications": map[string]bool{"eventsListChanged": true},
			"_meta": map[string]any{
				"io.modelcontextprotocol/protocolVersion":    "2026-07-28",
				"io.modelcontextprotocol/clientCapabilities": map[string]any{},
			},
		},
	}, "Mcp-Method", subscriptionsListenMethod)
	t.Cleanup(func() { _ = resp.Body.Close() })
	if ct := resp.Header.Get("Content-Type"); !strings.HasPrefix(ct, "text/event-stream") {
		t.Fatalf("listen is not an SSE stream: %s", ct)
	}

	r := bufio.NewReader(resp.Body)
	msg := c.readFrame(r)
	if method := frameMethod(msg); method != notificationsSubscriptionsAcknowledged {
		t.Fatalf("first frame = %q, want the acknowledgement", method)
	}
	params := frameParams(t, msg)
	honored, ok := params["notifications"].(map[string]any)
	if !ok {
		t.Fatalf("acknowledged filter unreadable: %v", params)
	}
	if _, present := honored["eventsListChanged"]; present {
		t.Fatalf("static catalog acked eventsListChanged it never declared: %v", honored)
	}
	// The correlation id rides _meta, like the push frames.
	meta := frameMetaOf(t, params)
	if meta["io.modelcontextprotocol/subscriptionId"] == nil {
		t.Fatalf("acknowledgement missing the correlation id: %v", meta)
	}
}

// The listen stream constants (used by the test) — the server side is
// the go-sdk's NATIVE subscriptions/listen implementation: it
// acknowledges with the honored filter (omitting every key the server
// never declared, ours included), sets the correlation id, and closes
// when nothing is honored. The static catalog makes that the correct,
// honest behavior — nothing to override.
const (
	subscriptionsListenMethod              = "subscriptions/listen"
	notificationsSubscriptionsAcknowledged = "notifications/subscriptions/acknowledged"
)
