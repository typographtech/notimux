package mcp

import (
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/jsonrpc"
	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/typograph/notimux/internal/store"
)

// testWhsec mints a spec-valid client secret: whsec_ + base64 of 24
// bytes.
func testWhsec(t *testing.T) string {
	t.Helper()
	raw := make([]byte, 24)
	if _, err := rand.Read(raw); err != nil {
		t.Fatalf("rand: %v", err)
	}
	return "whsec_" + base64.StdEncoding.EncodeToString(raw)
}

// subscribeClient connects an MCP client with the webhook-out custom
// methods registered for sending.
func subscribeClient(ctx context.Context, t *testing.T, serverURL, token string) *mcp.ClientSession {
	t.Helper()
	client := mcp.NewClient(&mcp.Implementation{Name: "notimux-subscribe-test", Version: "0"}, nil)
	if err := mcp.AddSendingCustomMethod[*SubscribeEventsParams, *SubscribeEventsResult](client, eventsMethodSubscribe); err != nil {
		t.Fatalf("register subscribe: %v", err)
	}
	if err := mcp.AddSendingCustomMethod[*UnsubscribeEventsParams, *UnsubscribeEventsResult](client, eventsMethodUnsubscribe); err != nil {
		t.Fatalf("register unsubscribe: %v", err)
	}
	tp := &mcp.StreamableClientTransport{
		Endpoint: serverURL + "/mcp",
		HTTPClient: &http.Client{Transport: &bearerTransport{
			token: token,
			base:  http.DefaultTransport,
		}},
	}
	cs, err := client.Connect(ctx, tp, nil)
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	t.Cleanup(func() { _ = cs.Close() })
	return cs
}

func mustSubscribe(ctx context.Context, t *testing.T, cs *mcp.ClientSession, name, stream, url, secret string, ttl *int64) *SubscribeEventsResult {
	t.Helper()
	params := &SubscribeEventsParams{Name: name, Arguments: pollArgs(stream), URL: url, Secret: secret}
	if ttl != nil {
		params.TtlSeconds = ttl
	}
	res, err := mcp.CallCustomMethod[*SubscribeEventsParams, *SubscribeEventsResult](ctx, cs, eventsMethodSubscribe, params)
	if err != nil {
		t.Fatalf("subscribe: %v", err)
	}
	return res
}

// subscribeExpectCode asserts the wire error (spec-literal table
// helper, mirroring pollExpectCode).
func subscribeExpectCode(ctx context.Context, t *testing.T, cs *mcp.ClientSession, name, stream, url, secret string, ttl *int64, wantCode int64, wantData ...string) {
	t.Helper()
	params := &SubscribeEventsParams{Name: name, Arguments: pollArgs(stream), URL: url, Secret: secret}
	if ttl != nil {
		params.TtlSeconds = ttl
	}
	_, err := mcp.CallCustomMethod[*SubscribeEventsParams, *SubscribeEventsResult](ctx, cs, eventsMethodSubscribe, params)
	if err == nil {
		t.Fatalf("expected error %d, got success", wantCode)
	}
	var wire *jsonrpc.Error
	if !errors.As(err, &wire) {
		t.Fatalf("error is not a wire error: %v", err)
	}
	if wire.Code != wantCode {
		t.Fatalf("code = %d, want %d (%v)", wire.Code, wantCode, wire)
	}
	for _, want := range wantData {
		if !strings.Contains(string(wire.Data), want) {
			t.Fatalf("data = %s, want it to contain %q", wire.Data, want)
		}
	}
}

// echoReceiver answers verification handshakes faithfully and counts
// how many it saw.
type echoReceiver struct {
	verifyStatus  int  // 0 = echo the challenge; else respond with this status
	echoWrong     bool // echo the wrong challenge
	verifications int
}

func (r *echoReceiver) handler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		body, _ := io.ReadAll(io.LimitReader(req.Body, 4<<10))
		var probe struct {
			Type      string `json:"type"`
			Challenge string `json:"challenge"`
		}
		_ = json.Unmarshal(body, &probe)
		if probe.Type == "verification" {
			r.verifications++
			if r.verifyStatus != 0 {
				w.WriteHeader(r.verifyStatus)
				return
			}
			ch := probe.Challenge
			if r.echoWrong {
				ch = "not-" + ch
			}
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(ch))
			return
		}
		w.WriteHeader(http.StatusOK)
	})
}

func TestSubscribeHappyPath(t *testing.T) {
	ctx := context.Background()
	ts, st, _, _, _ := newWebhookStack(t, true)

	recv := &echoReceiver{}
	rs := httptest.NewTLSServer(recv.handler())
	t.Cleanup(rs.Close)

	acct, streamID, token := streamWithSource(t, st, "github")
	cs := subscribeClient(ctx, t, ts.URL, token)

	before := time.Now()
	res := mustSubscribe(ctx, t, cs, "github.webhook", streamID, rs.URL, testWhsec(t), nil)

	if !strings.HasPrefix(res.ID, "sub_") {
		t.Fatalf("subscription id = %q, want sub_ prefix", res.ID)
	}
	if !res.DeliveryStatus.Active {
		t.Fatalf("deliveryStatus: %+v", res.DeliveryStatus)
	}
	if d := time.Until(res.DeliveryStatus.ExpiresAt); d < 6*24*time.Hour || d > 8*24*time.Hour {
		t.Fatalf("default TTL out of range: %v", d)
	}
	if before.After(res.DeliveryStatus.ExpiresAt) {
		t.Fatal("expiry in the past")
	}
	if recv.verifications != 1 {
		t.Fatalf("handshakes = %d, want 1", recv.verifications)
	}

	sub, err := st.GetWebhookSubscriptionByKey(ctx, acct.ID, rs.URL, "github.webhook", string(pollArgs(streamID)))
	if err != nil {
		t.Fatalf("registry row: %v", err)
	}
	if sub.ID != res.ID || sub.Status != store.WebhookSubActive {
		t.Fatalf("row = id %s status %s", sub.ID, sub.Status)
	}
	if sub.Secret == "" {
		t.Fatal("registry row lost the secret")
	}
}

func TestSubscribeIdempotentKey(t *testing.T) {
	ctx := context.Background()
	ts, st, _, _, _ := newWebhookStack(t, true)

	recv := &echoReceiver{}
	rs := httptest.NewTLSServer(recv.handler())
	t.Cleanup(rs.Close)

	_, streamID, token := streamWithSource(t, st, "github")
	cs := subscribeClient(ctx, t, ts.URL, token)

	first := mustSubscribe(ctx, t, cs, "github.webhook", streamID, rs.URL, testWhsec(t), nil)
	second := mustSubscribe(ctx, t, cs, "github.webhook", streamID, rs.URL, testWhsec(t), nil)

	if first.ID != second.ID {
		t.Fatalf("re-subscribe minted a new id: %q vs %q", first.ID, second.ID)
	}
	// The per-(principal, url) cache: the second subscribe skipped the
	// handshake.
	if recv.verifications != 1 {
		t.Fatalf("handshakes = %d, want 1 (cached verification)", recv.verifications)
	}
}

func TestSubscribeValidationTable(t *testing.T) {
	ctx := context.Background()
	ts, st, _, _, _ := newWebhookStack(t, true)

	recv := &echoReceiver{}
	rs := httptest.NewTLSServer(recv.handler())
	t.Cleanup(rs.Close)

	_, streamID, token := streamWithSource(t, st, "github")
	_, _, foreignToken := streamWithSource(t, st, "github")
	cs := subscribeClient(ctx, t, ts.URL, token)

	ttlLow, ttlHigh := int64(59), int64(2592001)

	t.Run("http url", func(t *testing.T) {
		subscribeExpectCode(ctx, t, cs, "github.webhook", streamID, "http://127.0.0.1:9/x", testWhsec(t), nil, -32602, "url")
	})
	t.Run("short secret", func(t *testing.T) {
		subscribeExpectCode(ctx, t, cs, "github.webhook", streamID, rs.URL, "whsec_too-short", nil, -32602, "secret")
	})
	t.Run("secret without prefix", func(t *testing.T) {
		subscribeExpectCode(ctx, t, cs, "github.webhook", streamID, rs.URL, base64.StdEncoding.EncodeToString(make([]byte, 32)), nil, -32602, "secret")
	})
	t.Run("ttl below the floor", func(t *testing.T) {
		subscribeExpectCode(ctx, t, cs, "github.webhook", streamID, rs.URL, testWhsec(t), &ttlLow, -32602, "ttlSeconds")
	})
	t.Run("ttl above the ceiling", func(t *testing.T) {
		subscribeExpectCode(ctx, t, cs, "github.webhook", streamID, rs.URL, testWhsec(t), &ttlHigh, -32602, "ttlSeconds")
	})
	t.Run("unknown event type", func(t *testing.T) {
		subscribeExpectCode(ctx, t, cs, "nope.event", streamID, rs.URL, testWhsec(t), nil, -32023)
	})
	t.Run("foreign stream", func(t *testing.T) {
		other := subscribeClient(ctx, t, ts.URL, foreignToken)
		subscribeExpectCode(ctx, t, other, "github.webhook", streamID, rs.URL, testWhsec(t), nil, -32024)
	})
	t.Run("source mismatch", func(t *testing.T) {
		_, stripeID, stripeToken := streamWithSource(t, st, "stripe")
		stripe := subscribeClient(ctx, t, ts.URL, stripeToken)
		subscribeExpectCode(ctx, t, stripe, "github.webhook", stripeID, rs.URL, testWhsec(t), nil, -32024)
	})
}

func TestSubscribeVerificationFails(t *testing.T) {
	ctx := context.Background()
	ts, st, _, _, _ := newWebhookStack(t, true)

	recv := &echoReceiver{verifyStatus: http.StatusNotFound}
	rs := httptest.NewTLSServer(recv.handler())
	t.Cleanup(rs.Close)

	acct, streamID, token := streamWithSource(t, st, "github")
	cs := subscribeClient(ctx, t, ts.URL, token)

	subscribeExpectCode(ctx, t, cs, "github.webhook", streamID, rs.URL, testWhsec(t), nil, -32027, "callback rejected")

	// A failed verification leaves no subscription behind.
	_, err := st.GetWebhookSubscriptionByKey(ctx, acct.ID, rs.URL, "github.webhook", string(pollArgs(streamID)))
	if !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("registry row survived a failed verification: %v", err)
	}
}

func TestSubscribeChallengeMismatch(t *testing.T) {
	ctx := context.Background()
	ts, st, _, _, _ := newWebhookStack(t, true)

	recv := &echoReceiver{echoWrong: true}
	rs := httptest.NewTLSServer(recv.handler())
	t.Cleanup(rs.Close)

	acct, streamID, token := streamWithSource(t, st, "github")
	cs := subscribeClient(ctx, t, ts.URL, token)

	subscribeExpectCode(ctx, t, cs, "github.webhook", streamID, rs.URL, testWhsec(t), nil, -32027, "challenge mismatch")
	_, err := st.GetWebhookSubscriptionByKey(ctx, acct.ID, rs.URL, "github.webhook", string(pollArgs(streamID)))
	if !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("registry row survived a mismatched challenge: %v", err)
	}
}

func TestSubscribeBlockedBySSRFGuard(t *testing.T) {
	// The strict guard (no AllowPrivate): a loopback callback is
	// refused at dial time — the production posture, proven against a
	// real TLS receiver.
	ctx := context.Background()
	ts, st, _, _, _ := newWebhookStack(t, false)

	recv := &echoReceiver{}
	rs := httptest.NewTLSServer(recv.handler())
	t.Cleanup(rs.Close)

	_, streamID, token := streamWithSource(t, st, "github")
	cs := subscribeClient(ctx, t, ts.URL, token)
	subscribeExpectCode(ctx, t, cs, "github.webhook", streamID, rs.URL, testWhsec(t), nil, -32027, "callback address blocked")
}

func TestUnsubscribe(t *testing.T) {
	ctx := context.Background()
	ts, st, _, queue, _ := newWebhookStack(t, true)

	recv := &echoReceiver{}
	rs := httptest.NewTLSServer(recv.handler())
	t.Cleanup(rs.Close)

	acct, streamID, token := streamWithSource(t, st, "github")
	cs := subscribeClient(ctx, t, ts.URL, token)
	res := mustSubscribe(ctx, t, cs, "github.webhook", streamID, rs.URL, testWhsec(t), nil)

	params := &UnsubscribeEventsParams{Name: "github.webhook", Arguments: pollArgs(streamID), URL: rs.URL}
	out, err := mcp.CallCustomMethod[*UnsubscribeEventsParams, *UnsubscribeEventsResult](ctx, cs, eventsMethodUnsubscribe, params)
	if err != nil {
		t.Fatalf("unsubscribe: %v", err)
	}
	if out.ID != res.ID {
		t.Fatalf("unsubscribe id = %q, want %q", out.ID, res.ID)
	}
	if _, err := st.GetWebhookSubscriptionByKey(ctx, acct.ID, rs.URL, "github.webhook", string(pollArgs(streamID))); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("row survived unsubscribe: %v", err)
	}
	if dues, _ := queue.Fetch(ctx, streamID, res.ID, 16); len(dues) != 0 {
		t.Fatalf("queue state survived unsubscribe: %d dues", len(dues))
	}

	// Second unsubscribe: same-key resolution fails with NotFound.
	_, err = mcp.CallCustomMethod[*UnsubscribeEventsParams, *UnsubscribeEventsResult](ctx, cs, eventsMethodUnsubscribe, params)
	if err == nil {
		t.Fatal("second unsubscribe should fail")
	}
	var wire *jsonrpc.Error
	if !errors.As(err, &wire) || wire.Code != -32023 {
		t.Fatalf("second unsubscribe error = %v, want -32023", err)
	}
}
