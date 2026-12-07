package mcp

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/jsonrpc"
	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/typograph/notimux/internal/core"
	"github.com/typograph/notimux/internal/core/logtest"
	"github.com/typograph/notimux/internal/ingest"
	"github.com/typograph/notimux/internal/store"
)

// eventsClient connects an MCP client with the events/* custom methods
// registered for sending.
func eventsClient(ctx context.Context, t *testing.T, serverURL, token string) *mcp.ClientSession {
	t.Helper()
	client := mcp.NewClient(&mcp.Implementation{Name: "notimux-events-test", Version: "0"}, nil)
	if err := mcp.AddSendingCustomMethod[*ListEventsParams, *ListEventsResult](client, eventsMethodList); err != nil {
		t.Fatalf("register list: %v", err)
	}
	if err := mcp.AddSendingCustomMethod[*PollEventsParams, *PollEventsResult](client, eventsMethodPoll); err != nil {
		t.Fatalf("register poll: %v", err)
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

// streamWithSource provisions a stream of the given source, owned by a
// fresh account, and returns (account, streamID, token).
func streamWithSource(t *testing.T, st *store.Store, source string) (core.Account, string, string) {
	t.Helper()
	ctx := context.Background()
	acct, err := st.CreateAccount(ctx, "events-owner")
	if err != nil {
		t.Fatalf("account: %v", err)
	}
	strm, err := st.CreateStream(ctx, acct.ID, "events stream", source)
	if err != nil {
		t.Fatalf("stream: %v", err)
	}
	adapter := map[string]ingest.Adapter{
		"github": ingest.GitHubAdapter{}, "stripe": ingest.StripeAdapter{},
		"swh": ingest.SWHAdapter{}, "generic": ingest.GenericAdapter{},
	}[source]
	result, err := adapter.Configure(ctx, ingest.ConfigureRequest{
		StreamID: strm.ID, BaseURL: "https://h.example.com",
	})
	if err != nil {
		t.Fatalf("configure: %v", err)
	}
	if err := st.SetIngestConfig(ctx, strm.ID, result.IngestConfig); err != nil {
		t.Fatalf("config: %v", err)
	}
	_, token, err := st.CreateToken(ctx, acct.ID, "events")
	if err != nil {
		t.Fatalf("token: %v", err)
	}
	return acct, strm.ID, token
}

func appendEnvelope(t *testing.T, log *logtest.Mem, streamID, eventID string, at time.Time) {
	t.Helper()
	env := &core.Envelope{
		StreamID:   streamID,
		EventID:    eventID,
		ReceivedAt: at,
		Blob:       []byte(`{"n":"` + eventID + `"}`),
		Meta:       map[string]string{"X-Github-Event": "push"},
	}
	if err := log.Append(context.Background(), env); err != nil {
		t.Fatalf("append: %v", err)
	}
}

func pollArgs(stream string) json.RawMessage {
	return rawJSON(map[string]string{"stream": stream})
}

func mustPoll(ctx context.Context, t *testing.T, cs *mcp.ClientSession, name, stream, cursor string, opts func(*PollEventsParams)) *PollEventsResult {
	t.Helper()
	params := &PollEventsParams{Name: name, Arguments: pollArgs(stream)}
	if cursor != "" {
		c := cursor
		params.Cursor = &c
	}
	if opts != nil {
		opts(params)
	}
	res, err := mcp.CallCustomMethod[*PollEventsParams, *PollEventsResult](ctx, cs, eventsMethodPoll, params)
	if err != nil {
		t.Fatalf("poll: %v", err)
	}
	return res
}

// pollExpectCode polls and asserts the wire error code (spec-literal
// table helper).
func pollExpectCode(ctx context.Context, t *testing.T, cs *mcp.ClientSession, params *PollEventsParams, wantCode int64, wantData ...string) {
	t.Helper()
	_, err := mcp.CallCustomMethod[*PollEventsParams, *PollEventsResult](ctx, cs, eventsMethodPoll, params)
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

func TestEventsListCatalog(t *testing.T) {
	ctx := context.Background()
	// The M2 lesson holds per-mode: never advertise what answers -32601.
	// A Queue-less server serves poll and push only; webhook-out rides
	// its configured queue.
	ts, st, _, _ := newTestStack(t, Options{})
	_, _, token := streamWithSource(t, st, "github")
	cs := eventsClient(ctx, t, ts.URL, token)

	res, err := mcp.CallCustomMethod[*ListEventsParams, *ListEventsResult](ctx, cs, eventsMethodList, &ListEventsParams{})
	if err != nil {
		t.Fatalf("events/list: %v", err)
	}
	if len(res.Events) != 3 {
		t.Fatalf("catalog has %d types, want 3", len(res.Events))
	}
	names := map[string]bool{}
	for _, et := range res.Events {
		names[et.Name] = true
		if len(et.Delivery) != 2 || et.Delivery[0] != "poll" || et.Delivery[1] != "push" {
			t.Fatalf("%s delivery = %v, want [poll push] without a queue", et.Name, et.Delivery)
		}
		var schema struct {
			Type     string   `json:"type"`
			Required []string `json:"required"`
		}
		if err := json.Unmarshal(et.InputSchema, &schema); err != nil || schema.Type != "object" {
			t.Fatalf("%s inputSchema: %v %s", et.Name, err, et.InputSchema)
		}
		if len(schema.Required) != 1 || schema.Required[0] != "stream" {
			t.Fatalf("%s required = %v", et.Name, schema.Required)
		}
	}
	for _, want := range []string{"github.webhook", "stripe.webhook", "webhook.received"} {
		if !names[want] {
			t.Fatalf("catalog missing %s", want)
		}
	}

	// The webhook stack advertises all three.
	wts, wst, _, _, _ := newWebhookStack(t, true)
	_, _, wtoken := streamWithSource(t, wst, "github")
	wcs := eventsClient(ctx, t, wts.URL, wtoken)
	wres, err := mcp.CallCustomMethod[*ListEventsParams, *ListEventsResult](ctx, wcs, eventsMethodList, &ListEventsParams{})
	if err != nil {
		t.Fatalf("events/list (webhook stack): %v", err)
	}
	for _, et := range wres.Events {
		if len(et.Delivery) != 3 || et.Delivery[2] != "webhook" {
			t.Fatalf("%s delivery = %v, want webhook advertised with its queue", et.Name, et.Delivery)
		}
	}
}

func TestEventsPollLifecycle(t *testing.T) {
	ctx := context.Background()
	ts, st, log, _ := newTestStack(t, Options{})
	_, streamID, token := streamWithSource(t, st, "github")
	cs := eventsClient(ctx, t, ts.URL, token)

	// Null cursor: start from now — nothing yet, a fresh cursor.
	res := mustPoll(ctx, t, cs, "github.webhook", streamID, "", nil)
	if len(res.Events) != 0 || res.Cursor == "" || res.Truncated || res.HasMore {
		t.Fatalf("bootstrap poll: %+v", res)
	}

	// Three deliveries land.
	base := time.Now().UTC()
	appendEnvelope(t, log, streamID, "evt_1", base)
	appendEnvelope(t, log, streamID, "evt_2", base.Add(time.Second))
	appendEnvelope(t, log, streamID, "evt_3", base.Add(2*time.Second))

	// Poll from the bootstrap cursor: all three, in order, with the §6
	// occurrence mapping.
	res = mustPoll(ctx, t, cs, "github.webhook", streamID, res.Cursor, nil)
	if len(res.Events) != 3 || res.Events[0].EventID != "evt_1" || res.Events[2].EventID != "evt_3" {
		t.Fatalf("events: %+v", res.Events)
	}
	if res.Truncated || res.HasMore {
		t.Fatalf("flags: %+v", res)
	}
	occ := res.Events[0]
	if occ.Name != "github.webhook" {
		t.Fatalf("name = %q", occ.Name)
	}
	if meta, ok := occ.Data["meta"].(map[string]any); !ok || meta["X-Github-Event"] != "push" {
		t.Fatalf("data.meta: %v", occ.Data)
	}
	body, ok := occ.Data["body"].(map[string]any)
	if !ok || body["n"] != "evt_1" {
		t.Fatalf("data.body: %v", occ.Data)
	}
	if !occ.Timestamp.Equal(base) {
		t.Fatalf("timestamp = %v, want %v", occ.Timestamp, base)
	}

	// Resuming from the returned cursor: nothing new.
	res = mustPoll(ctx, t, cs, "github.webhook", streamID, res.Cursor, nil)
	if len(res.Events) != 0 {
		t.Fatalf("drained poll returned %d events", len(res.Events))
	}

	// Pagination: maxEvents caps the batch, hasMore drives the drain.
	batch := func(p *PollEventsParams) {
		max := int64(2)
		p.MaxEvents = &max
	}
	res = mustPoll(ctx, t, cs, "github.webhook", streamID, encodePollCursor(streamID, 0), batch)
	if len(res.Events) != 2 || !res.HasMore {
		t.Fatalf("paginated batch: %d events, hasMore %v", len(res.Events), res.HasMore)
	}
	res = mustPoll(ctx, t, cs, "github.webhook", streamID, res.Cursor, batch)
	if len(res.Events) != 1 || res.HasMore {
		t.Fatalf("drain batch: %d events, hasMore %v", len(res.Events), res.HasMore)
	}
}

func TestEventsPollTruncatedByRetention(t *testing.T) {
	ctx := context.Background()
	ts, st, log, _ := newTestStack(t, Options{})
	_, streamID, token := streamWithSource(t, st, "github")
	cs := eventsClient(ctx, t, ts.URL, token)

	base := time.Now().UTC()
	appendEnvelope(t, log, streamID, "evt_1", base)
	appendEnvelope(t, log, streamID, "evt_2", base)
	appendEnvelope(t, log, streamID, "evt_3", base)

	// Retention evicted the first two; a cursor that precedes them reads
	// a gap: truncated=true, delivery starts at the oldest retained.
	log.DropBefore(streamID, 3)

	res := mustPoll(ctx, t, cs, "github.webhook", streamID, encodePollCursor(streamID, 0), nil)
	if !res.Truncated {
		t.Fatal("retention gap should set truncated")
	}
	if len(res.Events) != 1 || res.Events[0].EventID != "evt_3" {
		t.Fatalf("gap recovery events: %+v", res.Events)
	}
}

func TestEventsPollMaxAgeMs(t *testing.T) {
	ctx := context.Background()
	ts, st, log, _ := newTestStack(t, Options{})
	_, streamID, token := streamWithSource(t, st, "github")
	cs := eventsClient(ctx, t, ts.URL, token)

	now := time.Now().UTC()
	appendEnvelope(t, log, streamID, "evt_old", now.Add(-10*time.Minute))
	appendEnvelope(t, log, streamID, "evt_new1", now)
	appendEnvelope(t, log, streamID, "evt_new2", now.Add(time.Second))

	// A stale cursor with a five-minute floor: the old event is
	// discarded and reported via truncated; the cursor advances past it,
	// so the next poll is clean.
	age := int64(5 * time.Minute / time.Millisecond)
	res := mustPoll(ctx, t, cs, "github.webhook", streamID, encodePollCursor(streamID, 0), func(p *PollEventsParams) {
		p.MaxAgeMs = &age
	})
	if !res.Truncated {
		t.Fatal("maxAgeMs discard should set truncated")
	}
	if len(res.Events) != 2 || res.Events[0].EventID != "evt_new1" {
		t.Fatalf("aged events: %+v", res.Events)
	}
	res = mustPoll(ctx, t, cs, "github.webhook", streamID, res.Cursor, nil)
	if res.Truncated || len(res.Events) != 0 {
		t.Fatalf("post-floor poll: %+v", res)
	}
}

func TestEventsPollAuthzTable(t *testing.T) {
	// Spec-literal error-code table (M4 acceptance): every branch a
	// poll client can hit, asserting the wire code and typed data.
	ctx := context.Background()
	ts, st, _, _ := newTestStack(t, Options{})
	_, streamID, token := streamWithSource(t, st, "github")
	cs := eventsClient(ctx, t, ts.URL, token)

	t.Run("unknown event name", func(t *testing.T) {
		pollExpectCode(ctx, t, cs, &PollEventsParams{
			Name: "nope.webhook", Arguments: pollArgs(streamID),
		}, codeNotFound, `"kind":"event"`)
	})

	t.Run("foreign stream", func(t *testing.T) {
		_, otherStream, _ := streamWithSource(t, st, "github")
		pollExpectCode(ctx, t, cs, &PollEventsParams{
			Name: "github.webhook", Arguments: pollArgs(otherStream),
		}, codeForbidden)
	})

	t.Run("deleted stream", func(t *testing.T) {
		_, doomed, _ := streamWithSource(t, st, "github")
		if err := st.DeleteStream(ctx, "acct-owner", doomed); err == nil {
			t.Fatal("delete with wrong owner should fail")
		}
		// Delete through the owning account: token minted above belongs
		// to it.
		owner, err := st.GetStream(ctx, doomed)
		if err != nil {
			t.Fatal(err)
		}
		if err := st.DeleteStream(ctx, owner.OwnerAccount, doomed); err != nil {
			t.Fatalf("delete: %v", err)
		}
		pollExpectCode(ctx, t, cs, &PollEventsParams{
			Name: "github.webhook", Arguments: pollArgs(doomed),
		}, codeForbidden)
	})

	t.Run("source binding mismatch", func(t *testing.T) {
		_, genericStream, _ := streamWithSource(t, st, "generic")
		pollExpectCode(ctx, t, cs, &PollEventsParams{
			Name: "github.webhook", Arguments: pollArgs(genericStream),
		}, codeForbidden)
	})

	t.Run("untyped view serves any source", func(t *testing.T) {
		// webhook.received is the untyped view: a github stream under it
		// is legitimate.
		_, ghStream, ghToken := streamWithSource(t, st, "github")
		cs2 := eventsClient(ctx, t, ts.URL, ghToken)
		if _, err := mcp.CallCustomMethod[*PollEventsParams, *PollEventsResult](ctx, cs2, eventsMethodPoll, &PollEventsParams{
			Name: "webhook.received", Arguments: pollArgs(ghStream),
		}); err != nil {
			t.Fatalf("webhook.received should serve a github stream: %v", err)
		}
	})

	// The InvalidParams family — the client must fix the request.
	for _, tc := range []struct {
		name   string
		params *PollEventsParams
	}{
		{"missing arguments", &PollEventsParams{Name: "github.webhook"}},
		{"missing stream argument", &PollEventsParams{Name: "github.webhook", Arguments: rawJSON(map[string]string{})}},
		{"malformed cursor", &PollEventsParams{
			Name: "github.webhook", Arguments: pollArgs(streamID), Cursor: strPtr("!!!not-base64!!!"),
		}},
		{"cursor from another stream", &PollEventsParams{
			Name: "github.webhook", Arguments: pollArgs(streamID), Cursor: strPtr(encodePollCursor("strm_other", 5)),
		}},
		{"negative maxEvents", &PollEventsParams{
			Name: "github.webhook", Arguments: pollArgs(streamID), MaxEvents: int64Ptr(-1),
		}},
		{"negative maxAgeMs", &PollEventsParams{
			Name: "github.webhook", Arguments: pollArgs(streamID), MaxAgeMs: int64Ptr(-1),
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pollExpectCode(ctx, t, cs, tc.params, codeInvalidP)
		})
	}
}

func strPtr(s string) *string { return &s }
func int64Ptr(n int64) *int64 { return &n }
