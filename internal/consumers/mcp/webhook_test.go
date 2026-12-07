package mcp

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"crypto/tls"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/typograph/notimux/internal/core/logtest"
	"github.com/typograph/notimux/internal/delivery"
	"github.com/typograph/notimux/internal/delivery/memtest"
	"github.com/typograph/notimux/internal/ingest"
	"github.com/typograph/notimux/internal/store"
	"github.com/typograph/notimux/internal/streams"
)

// newWebhookStack spins the full stack with webhook-out enabled over a
// memtest queue (ROADMAP.md §4 seam): SSRF-relaxed for localhost
// receivers when relaxGuard is set, millisecond engine cadence, and the
// engine running until the test ends. Returns the queue for teardown
// assertions and the Server for direct poking.
func newWebhookStack(t *testing.T, relaxGuard bool) (*httptest.Server, *store.Store, *logtest.Mem, *memtest.Mem, *Server) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)

	st, err := store.OpenSQLite(ctx, t.TempDir()+"/test.db")
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })
	if err := st.Migrate(ctx); err != nil {
		t.Fatalf("migrate: %v", err)
	}

	log := logtest.NewMem()
	queue := memtest.New(log)
	opts := Options{
		Store: st,
		Log:   log,
		Streams: streams.New(streams.Options{
			Store:    st,
			Log:      log,
			Registry: ingest.NewRegistry(ingest.GitHubAdapter{}, ingest.StripeAdapter{}, ingest.SWHAdapter{}, ingest.GenericAdapter{}),
			BaseURL:  "https://hooks.example.com",
			Logger:   noopLogger(),
		}),
		Version:              "test",
		Logger:               noopLogger(),
		AdvertiseEvents:      true,
		Queue:                queue,
		WebhookAllowPrivate:  relaxGuard,
		WebhookTLS:           &tls.Config{InsecureSkipVerify: true}, // test receivers are self-signed
		DeliveryTick:         5 * time.Millisecond,
		DeliveryRetryBackoff: func(int64) time.Duration { return 2 * time.Millisecond },
	}
	srv := New(opts)
	srv.StartDeliveryEngine(ctx)

	ts := httptest.NewServer(srv.Handler())
	t.Cleanup(ts.Close)
	return ts, st, log, queue, srv
}

// receivedPost is one callback POST as the receiver saw it. Key is the
// dedup identity the receiver actually uses: the body's eventId for
// event posts (per SEP-3415 the webhook-id is a per-attempt message
// identity, never derived from eventId), the webhook-id for envelopes.
type receivedPost struct {
	ID     string // webhook-id — minted per attempt
	Key    string // dedup identity (eventId for events)
	SubID  string // X-MCP-Subscription-Id
	TS     string // webhook-timestamp
	Sig    string // webhook-signature
	Type   string // "" for events; "gap" / "terminated" for envelopes
	Body   []byte
	Status int // what the receiver answered
}

// deliveryReceiver is the ROADMAP.md §12 webhook-out harness: a raw
// receiver that records every POST, answers verification handshakes,
// and lets a test script its responses per (webhook-id, attempt).
type deliveryReceiver struct {
	mu         sync.Mutex
	posts      []receivedPost
	attempts   map[string]int
	verifs     int
	failPolicy func(id string, attempt int) int // nil → always 200
	delay      time.Duration                    // hold each response (pacing for gap tests)
}

func newDeliveryReceiver() *deliveryReceiver {
	return &deliveryReceiver{attempts: make(map[string]int)}
}

func (r *deliveryReceiver) ServeHTTP(w http.ResponseWriter, req *http.Request) {
	body, _ := io.ReadAll(io.LimitReader(req.Body, 1<<20))
	var probe struct {
		Type      string `json:"type"`
		Challenge string `json:"challenge"`
		Error     *struct {
			Code int `json:"code"`
		} `json:"error"`
	}
	_ = json.Unmarshal(body, &probe)

	if probe.Type == "verification" {
		r.mu.Lock()
		r.verifs++
		r.mu.Unlock()
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(probe.Challenge))
		return
	}

	// The dedup key a real receiver uses: the body's eventId for
	// event posts (SEP-3415 — the webhook-id is a per-attempt message
	// identity, never derived from eventId); the webhook-id for
	// non-event envelopes.
	id := req.Header.Get("webhook-id")
	key := id
	if probe.Type == "" {
		var ev struct {
			EventID string `json:"eventId"`
		}
		if json.Unmarshal(body, &ev) == nil && ev.EventID != "" {
			key = ev.EventID
		}
	}

	r.mu.Lock()
	r.attempts[key]++
	attempt := r.attempts[key]
	status := http.StatusOK
	if r.failPolicy != nil {
		status = r.failPolicy(key, attempt)
	}
	delay := r.delay
	r.posts = append(r.posts, receivedPost{
		ID:     id,
		Key:    key,
		SubID:  req.Header.Get("X-MCP-Subscription-Id"),
		TS:     req.Header.Get("webhook-timestamp"),
		Sig:    req.Header.Get("webhook-signature"),
		Type:   probe.Type,
		Body:   append([]byte(nil), body...),
		Status: status,
	})
	r.mu.Unlock()

	if delay > 0 {
		time.Sleep(delay)
	}
	w.WriteHeader(status)
}

func (r *deliveryReceiver) eventPosts() []receivedPost {
	r.mu.Lock()
	defer r.mu.Unlock()
	var out []receivedPost
	for _, p := range r.posts {
		if p.Type == "" {
			out = append(out, p)
		}
	}
	return out
}

func (r *deliveryReceiver) envelopePosts(typ string) []receivedPost {
	r.mu.Lock()
	defer r.mu.Unlock()
	var out []receivedPost
	for _, p := range r.posts {
		if p.Type == typ {
			out = append(out, p)
		}
	}
	return out
}

func (r *deliveryReceiver) attemptsFor(id string) int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.attempts[id]
}

// waitFor polls cond until it holds or the timeout lapses.
func waitFor(t *testing.T, timeout time.Duration, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// verifyPostSig recomputes the Standard Webhooks signature — the
// receiver-side check every real receiver performs.
func verifyPostSig(t *testing.T, secret []byte, p receivedPost) {
	t.Helper()
	mac := hmac.New(sha256.New, secret)
	mac.Write([]byte(p.ID + "." + p.TS + "."))
	mac.Write(p.Body)
	want := "v1," + base64.StdEncoding.EncodeToString(mac.Sum(nil))
	if p.Sig != want {
		t.Fatalf("signature mismatch for %s: got %s, want %s", p.ID, p.Sig, want)
	}
}

// eventBody is the delivery body as the receiver parses it.
type eventBody struct {
	EventID   string    `json:"eventId"`
	Name      string    `json:"name"`
	Timestamp time.Time `json:"timestamp"`
	Data      struct {
		Body map[string]any `json:"body"`
	} `json:"data"`
	Cursor string `json:"cursor"`
}

func TestWebhookDeliveryEndToEnd(t *testing.T) {
	ctx := context.Background()
	ts, st, log, _, _ := newWebhookStack(t, true)

	recv := newDeliveryReceiver()
	rs := httptest.NewTLSServer(recv)
	t.Cleanup(rs.Close)

	secretString := testWhsec(t)
	secret, err := delivery.DecodeSecret(secretString)
	if err != nil {
		t.Fatalf("decode secret: %v", err)
	}

	acct, streamID, token := streamWithSource(t, st, "github")
	cs := subscribeClient(ctx, t, ts.URL, token)
	res := mustSubscribe(ctx, t, cs, "github.webhook", streamID, rs.URL, secretString, nil)

	appendEnvelope(t, log, streamID, "evt_alpha", time.Now())
	appendEnvelope(t, log, streamID, "evt_beta", time.Now())

	waitFor(t, 3*time.Second, "both deliveries", func() bool {
		return len(recv.eventPosts()) == 2
	})

	posts := recv.eventPosts()
	wantIDs := []string{"evt_alpha", "evt_beta"}
	for i, p := range posts {
		if p.Key != wantIDs[i] {
			t.Fatalf("post %d dedup key = %q, want %q", i, p.Key, wantIDs[i])
		}
		if p.SubID != res.ID {
			t.Fatalf("post %d subscription id = %q, want %q", i, p.SubID, res.ID)
		}
		verifyPostSig(t, secret, p)

		var body eventBody
		if err := json.Unmarshal(p.Body, &body); err != nil {
			t.Fatalf("post %d body: %v", i, err)
		}
		if body.EventID != wantIDs[i] || body.Name != "github.webhook" {
			t.Fatalf("post %d body = %+v", i, body)
		}
		if body.Data.Body["n"] != wantIDs[i] {
			t.Fatalf("post %d data.body = %v", i, body.Data.Body)
		}
		seq, err := decodePollCursor(body.Cursor, streamID)
		if err != nil || seq != int64(i+1) {
			t.Fatalf("post %d cursor decodes to seq %d (%v), want %d", i, seq, err, i+1)
		}
	}

	// The deliveryStatus read path: the idempotent re-subscribe (the
	// verification is cached) reports the last successful delivery and
	// no error.
	again := mustSubscribe(ctx, t, cs, "github.webhook", streamID, rs.URL, secretString, nil)
	if again.ID != res.ID {
		t.Fatalf("re-subscribe id = %q, want %q", again.ID, res.ID)
	}
	if again.DeliveryStatus.LastDeliveryAt == nil {
		t.Fatal("deliveryStatus.lastDeliveryAt not set")
	}
	if again.DeliveryStatus.LastError != nil {
		t.Fatalf("deliveryStatus.lastError = %v", *again.DeliveryStatus.LastError)
	}
	_ = acct
}

// TestWebhookRetryThenSuccess is the duplicate-delivery chaos case
// (ROADMAP.md §12): at-least-once means a failing receiver sees the
// same event several times — each attempt under a FRESH webhook-id
// (SEP-3415: never derived from eventId), so receiver-side dedup runs
// on the body's eventId, which is stable across every redelivery.
func TestWebhookRetryThenSuccess(t *testing.T) {
	ctx := context.Background()
	ts, st, log, _, _ := newWebhookStack(t, true)

	recv := newDeliveryReceiver()
	recv.failPolicy = func(id string, attempt int) int {
		if id == "evt_flaky" && attempt <= 2 {
			return http.StatusInternalServerError
		}
		return http.StatusOK
	}
	rs := httptest.NewTLSServer(recv)
	t.Cleanup(rs.Close)

	secretString := testWhsec(t)
	_, streamID, token := streamWithSource(t, st, "github")
	cs := subscribeClient(ctx, t, ts.URL, token)
	mustSubscribe(ctx, t, cs, "github.webhook", streamID, rs.URL, secretString, nil)

	appendEnvelope(t, log, streamID, "evt_flaky", time.Now())

	waitFor(t, 5*time.Second, "flaky event delivered on retry", func() bool {
		return recv.attemptsFor("evt_flaky") == 3
	})

	posts := recv.eventPosts()
	if len(posts) != 3 {
		t.Fatalf("posts = %d, want 3 (two failures, one success)", len(posts))
	}
	seenIDs := map[string]bool{}
	for i, p := range posts {
		// SEP-3415: the webhook-id is minted per attempt — every retry
		// carries a fresh one, never derived from eventId.
		if seenIDs[p.ID] {
			t.Fatalf("post %d reused webhook-id %q across attempts", i, p.ID)
		}
		seenIDs[p.ID] = true
		if p.Key != "evt_flaky" {
			t.Fatalf("post %d body eventId = %q, want the stable evt_flaky", i, p.Key)
		}
		var body eventBody
		if err := json.Unmarshal(p.Body, &body); err != nil || body.EventID != "evt_flaky" {
			t.Fatalf("post %d body: %v %s", i, err, p.Body)
		}
	}
	if posts[2].Status != http.StatusOK || posts[0].Status != http.StatusInternalServerError {
		t.Fatalf("attempt statuses = %d, %d, %d", posts[0].Status, posts[1].Status, posts[2].Status)
	}

	// A worked-off retry clears the error state.
	again := mustSubscribe(ctx, t, cs, "github.webhook", streamID, rs.URL, secretString, nil)
	if again.DeliveryStatus.LastError != nil {
		t.Fatalf("lastError = %v after eventual success", *again.DeliveryStatus.LastError)
	}
}

// TestWebhookGiveUp proves the bounded-retry contract: five attempts,
// then the event is abandoned with a categorical receipt — and the
// subscription keeps serving later events.
func TestWebhookGiveUp(t *testing.T) {
	ctx := context.Background()
	ts, st, log, _, _ := newWebhookStack(t, true)

	recv := newDeliveryReceiver()
	recv.failPolicy = func(id string, _ int) int {
		if id == "evt_doomed" {
			return http.StatusInternalServerError
		}
		return http.StatusOK
	}
	rs := httptest.NewTLSServer(recv)
	t.Cleanup(rs.Close)

	secretString := testWhsec(t)
	_, streamID, token := streamWithSource(t, st, "github")
	cs := subscribeClient(ctx, t, ts.URL, token)
	mustSubscribe(ctx, t, cs, "github.webhook", streamID, rs.URL, secretString, nil)

	appendEnvelope(t, log, streamID, "evt_doomed", time.Now())
	waitFor(t, 5*time.Second, "give-up after the attempt bound", func() bool {
		return recv.attemptsFor("evt_doomed") == 5
	})
	time.Sleep(150 * time.Millisecond)
	if n := recv.attemptsFor("evt_doomed"); n != 5 {
		t.Fatalf("attempts = %d after give-up, want 5", n)
	}

	// The receipt is categorical and visible on the status read path.
	again := mustSubscribe(ctx, t, cs, "github.webhook", streamID, rs.URL, secretString, nil)
	if again.DeliveryStatus.LastError == nil || *again.DeliveryStatus.LastError != "delivery failed" {
		t.Fatalf("lastError = %+v, want \"delivery failed\"", again.DeliveryStatus.LastError)
	}

	// The subscription is not suspended (the deferred spec MAY): the
	// next event delivers normally.
	appendEnvelope(t, log, streamID, "evt_after", time.Now())
	waitFor(t, 3*time.Second, "delivery after a give-up", func() bool {
		return recv.attemptsFor("evt_after") == 1
	})
}

// TestWebhookGone pins the non-retryable class: 410 is consumed, not
// retried (ROADMAP.md §11 M6).
func TestWebhookGone(t *testing.T) {
	ctx := context.Background()
	ts, st, log, _, _ := newWebhookStack(t, true)

	recv := newDeliveryReceiver()
	recv.failPolicy = func(id string, _ int) int {
		if id == "evt_gone" {
			return http.StatusGone
		}
		return http.StatusOK
	}
	rs := httptest.NewTLSServer(recv)
	t.Cleanup(rs.Close)

	secretString := testWhsec(t)
	_, streamID, token := streamWithSource(t, st, "github")
	cs := subscribeClient(ctx, t, ts.URL, token)
	mustSubscribe(ctx, t, cs, "github.webhook", streamID, rs.URL, secretString, nil)

	appendEnvelope(t, log, streamID, "evt_gone", time.Now())
	waitFor(t, 3*time.Second, "the single 410 attempt", func() bool {
		return recv.attemptsFor("evt_gone") == 1
	})
	time.Sleep(150 * time.Millisecond)
	if n := recv.attemptsFor("evt_gone"); n != 1 {
		t.Fatalf("410 retried: %d attempts", n)
	}

	again := mustSubscribe(ctx, t, cs, "github.webhook", streamID, rs.URL, secretString, nil)
	if again.DeliveryStatus.LastError == nil || *again.DeliveryStatus.LastError != "callback gone" {
		t.Fatalf("lastError = %+v, want \"callback gone\"", again.DeliveryStatus.LastError)
	}
}

// TestWebhookTerminatedOnStreamDelete closes the revocation loop the
// M5 manual test verified for push, now for webhook-out: deleting the
// stream ends the subscription with a signed terminated envelope, and
// the registry row goes away.
func TestWebhookTerminatedOnStreamDelete(t *testing.T) {
	ctx := context.Background()
	ts, st, log, _, _ := newWebhookStack(t, true)

	recv := newDeliveryReceiver()
	rs := httptest.NewTLSServer(recv)
	t.Cleanup(rs.Close)

	secretString := testWhsec(t)
	secret, _ := delivery.DecodeSecret(secretString)
	acct, streamID, token := streamWithSource(t, st, "github")
	cs := subscribeClient(ctx, t, ts.URL, token)
	res := mustSubscribe(ctx, t, cs, "github.webhook", streamID, rs.URL, secretString, nil)

	appendEnvelope(t, log, streamID, "evt_last", time.Now())
	waitFor(t, 3*time.Second, "delivery before revocation", func() bool {
		return len(recv.eventPosts()) == 1
	})

	if err := st.DeleteStream(ctx, acct.ID, streamID); err != nil {
		t.Fatalf("delete stream: %v", err)
	}

	waitFor(t, 3*time.Second, "the terminated envelope", func() bool {
		return len(recv.envelopePosts("terminated")) == 1
	})
	post := recv.envelopePosts("terminated")[0]
	verifyPostSig(t, secret, post)
	if post.SubID != res.ID {
		t.Fatalf("terminated envelope sub id = %q", post.SubID)
	}
	var body struct {
		Type  string `json:"type"`
		Error *struct {
			Code    int    `json:"code"`
			Message string `json:"message"`
			Data    struct {
				Reason string `json:"reason"`
			} `json:"data"`
		} `json:"error"`
	}
	if err := json.Unmarshal(post.Body, &body); err != nil {
		t.Fatalf("terminated body: %v", err)
	}
	if body.Type != "terminated" || body.Error == nil || body.Error.Code != -32024 || body.Error.Data.Reason != "access revoked" {
		t.Fatalf("terminated body = %s", post.Body)
	}

	waitFor(t, 2*time.Second, "registry teardown", func() bool {
		_, err := st.GetWebhookSubscriptionByKey(ctx, acct.ID, rs.URL, "github.webhook", string(pollArgs(streamID)))
		return errors.Is(err, store.ErrNotFound)
	})
}

// TestWebhookGapOnEviction pins the gap envelope: positions lost to
// retention eviction mid-subscription are announced before delivery
// resumes (ROADMAP.md §6).
func TestWebhookGapOnEviction(t *testing.T) {
	ctx := context.Background()
	ts, st, log, _, _ := newWebhookStack(t, true)

	recv := newDeliveryReceiver()
	recv.delay = 200 * time.Millisecond // hold the engine mid-pass while the test evicts
	rs := httptest.NewTLSServer(recv)
	t.Cleanup(rs.Close)

	secretString := testWhsec(t)
	_, streamID, token := streamWithSource(t, st, "github")
	cs := subscribeClient(ctx, t, ts.URL, token)
	mustSubscribe(ctx, t, cs, "github.webhook", streamID, rs.URL, secretString, nil)

	// Position 1 is in flight when 2 and 3 land — then 1 and 2 are
	// evicted before the engine ever fetches them.
	appendEnvelope(t, log, streamID, "evt_one", time.Now())
	waitFor(t, 3*time.Second, "the in-flight delivery", func() bool {
		return recv.attemptsFor("evt_one") == 1
	})
	appendEnvelope(t, log, streamID, "evt_two", time.Now())
	appendEnvelope(t, log, streamID, "evt_three", time.Now())
	log.DropBefore(streamID, 3)

	waitFor(t, 5*time.Second, "the gap envelope and the surviving event", func() bool {
		return len(recv.envelopePosts("gap")) == 1 && recv.attemptsFor("evt_three") == 1
	})

	gap := recv.envelopePosts("gap")[0]
	var body struct {
		Type   string `json:"type"`
		Cursor string `json:"cursor"`
	}
	if err := json.Unmarshal(gap.Body, &body); err != nil || body.Type != "gap" {
		t.Fatalf("gap body: %v %s", err, gap.Body)
	}
	if seq, err := decodePollCursor(body.Cursor, streamID); err != nil || seq != 2 {
		t.Fatalf("gap cursor = seq %d (%v), want 2", seq, err)
	}
	// evt_two was evicted before delivery: it must never arrive.
	if recv.attemptsFor("evt_two") != 0 {
		t.Fatalf("evicted evt_two was delivered: %d attempts", recv.attemptsFor("evt_two"))
	}
	// Exactly one gap, not one per pass.
	time.Sleep(150 * time.Millisecond)
	if n := len(recv.envelopePosts("gap")); n != 1 {
		t.Fatalf("gap envelopes = %d, want 1", n)
	}
}

// TestWebhookOrderTolerance is the out-of-order chaos case (ROADMAP.md
// §12): a Nak'd first event redelivers after the second event has
// already been delivered. Receivers reconcile by cursor/eventId, and
// the receiver harness proves the ordering actually inverts — with
// every post still individually signed and cursor-bearing.
func TestWebhookOrderTolerance(t *testing.T) {
	ctx := context.Background()
	ts, st, log, _, _ := newWebhookStack(t, true)

	recv := newDeliveryReceiver()
	recv.failPolicy = func(id string, attempt int) int {
		if id == "evt_first" && attempt == 1 {
			return http.StatusInternalServerError // Nak the first event once
		}
		return http.StatusOK
	}
	rs := httptest.NewTLSServer(recv)
	t.Cleanup(rs.Close)

	secretString := testWhsec(t)
	secret, _ := delivery.DecodeSecret(secretString)
	_, streamID, token := streamWithSource(t, st, "github")
	cs := subscribeClient(ctx, t, ts.URL, token)
	mustSubscribe(ctx, t, cs, "github.webhook", streamID, rs.URL, secretString, nil)

	appendEnvelope(t, log, streamID, "evt_first", time.Now())
	appendEnvelope(t, log, streamID, "evt_second", time.Now())

	waitFor(t, 5*time.Second, "both events delivered (first on retry)", func() bool {
		return recv.attemptsFor("evt_first") == 2 && recv.attemptsFor("evt_second") == 1
	})

	posts := recv.eventPosts()
	if len(posts) != 3 {
		t.Fatalf("posts = %d, want 3", len(posts))
	}
	// The inversion: evt_second's success precedes evt_first's.
	if posts[0].Key != "evt_first" || posts[1].Key != "evt_second" || posts[2].Key != "evt_first" {
		order := []string{posts[0].ID, posts[1].ID, posts[2].ID}
		t.Fatalf("delivery order = %v, want [evt_first evt_second evt_first]", order)
	}
	for _, p := range posts {
		verifyPostSig(t, secret, p)
		var body eventBody
		if err := json.Unmarshal(p.Body, &body); err != nil {
			t.Fatalf("body: %v", err)
		}
	}
}

// TestWebhookUnsubscribeStopsDelivery: eager teardown means no
// in-flight backlog leaks after unsubscribe.
func TestWebhookUnsubscribeStopsDelivery(t *testing.T) {
	ctx := context.Background()
	ts, st, log, _, _ := newWebhookStack(t, true)

	recv := newDeliveryReceiver()
	rs := httptest.NewTLSServer(recv)
	t.Cleanup(rs.Close)

	secretString := testWhsec(t)
	_, streamID, token := streamWithSource(t, st, "github")
	cs := subscribeClient(ctx, t, ts.URL, token)
	mustSubscribe(ctx, t, cs, "github.webhook", streamID, rs.URL, secretString, nil)

	appendEnvelope(t, log, streamID, "evt_before", time.Now())
	waitFor(t, 3*time.Second, "delivery before unsubscribe", func() bool {
		return len(recv.eventPosts()) == 1
	})

	params := &UnsubscribeEventsParams{Name: "github.webhook", Arguments: pollArgs(streamID), URL: rs.URL}
	if _, err := mcp.CallCustomMethod[*UnsubscribeEventsParams, *UnsubscribeEventsResult](ctx, cs, eventsMethodUnsubscribe, params); err != nil {
		t.Fatalf("unsubscribe: %v", err)
	}
	appendEnvelope(t, log, streamID, "evt_after", time.Now())
	time.Sleep(200 * time.Millisecond)
	if recv.attemptsFor("evt_after") != 0 {
		t.Fatal("event delivered after unsubscribe")
	}
}

// TestWebhookEngineWatermarkErrorSkipsSub pins the review-batch
// hardening: with no basis for gap detection (Watermark failing), the
// engine skips the subscription this pass — it must NOT guess a
// position and emit a false gap, whose cursor would tell a trusting
// receiver to skip events. The skipped due stays in flight (the
// broker's AckWait semantics), so the control leg runs on a second,
// untouched subscription. The engine here is never started; the test
// drives deliver() directly for determinism.
func TestWebhookEngineWatermarkErrorSkipsSub(t *testing.T) {
	ctx := context.Background()
	st, err := store.OpenSQLite(ctx, t.TempDir()+"/wm.db")
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })
	if err := st.Migrate(ctx); err != nil {
		t.Fatalf("migrate: %v", err)
	}
	log := logtest.NewMem()
	queue := memtest.New(log)

	recv := newDeliveryReceiver()
	rs := httptest.NewTLSServer(recv)
	t.Cleanup(rs.Close)

	acct, err := st.CreateAccount(ctx, "wm-probe")
	if err != nil {
		t.Fatalf("account: %v", err)
	}
	mkSub := func(name, eventID string) (store.WebhookSubscription, string) {
		strm, err := st.CreateStream(ctx, acct.ID, name, "github")
		if err != nil {
			t.Fatalf("stream: %v", err)
		}
		now := time.Now()
		sub := store.WebhookSubscription{
			ID:           "sub_wm_" + name,
			OwnerAccount: acct.ID,
			StreamID:     strm.ID,
			URL:          rs.URL,
			EventName:    "github.webhook",
			Arguments:    `{"stream":"` + strm.ID + `"}`,
			Secret:       testWhsec(t),
			Status:       store.WebhookSubActive,
			ExpiresAt:    now.Add(time.Hour),
			CreatedAt:    now,
			UpdatedAt:    now,
		}
		if err := st.UpsertWebhookSubscription(ctx, &sub); err != nil {
			t.Fatalf("upsert sub: %v", err)
		}
		appendEnvelope(t, log, strm.ID, eventID, now)
		if err := queue.Ensure(ctx, strm.ID, sub.ID, 0); err != nil {
			t.Fatalf("ensure queue: %v", err)
		}
		return sub, strm.ID
	}
	subA, _ := mkSub("broken leg", "evt_wm")
	subB, _ := mkSub("control leg", "evt_ctl")

	srv := New(Options{
		Store:               st,
		Log:                 log,
		Queue:               queue,
		Version:             "test",
		Logger:              noopLogger(),
		WebhookAllowPrivate: true,
		WebhookTLS:          &tls.Config{InsecureSkipVerify: true},
	})
	if srv.engine == nil {
		t.Fatal("engine not built")
	}

	// The broken view: Watermark fails, everything else works. The pass
	// skips the subscription entirely — no delivery, and crucially no
	// false gap envelope.
	srv.engine.queue = brokenWatermark{queue}
	srv.engine.deliver(ctx, subA)
	if posts := recv.eventPosts(); len(posts) != 0 {
		t.Fatalf("delivered despite watermark failure: %+v", posts)
	}
	if gaps := recv.envelopePosts("gap"); len(gaps) != 0 {
		t.Fatalf("false gap emitted on a watermark failure: %+v", gaps)
	}

	// Control leg on the untouched subscription: the healthy watermark
	// delivers on the very same call shape — the skip was the
	// watermark, nothing else.
	srv.engine.queue = queue
	srv.engine.deliver(ctx, subB)
	if posts := recv.eventPosts(); len(posts) != 1 || posts[0].Key != "evt_ctl" {
		t.Fatalf("control delivery = %+v", posts)
	}
}

// brokenWatermark fails only Watermark — the exact transient the
// hardening guards against.
type brokenWatermark struct{ deliveryQueue }

func (b brokenWatermark) Watermark(context.Context, string, string) (int64, error) {
	return 0, errors.New("queue unavailable")
}

// TestWebhookExpiredGrantSwept exercises the engine's TTL sweep
// (ROADMAP.md §4, the one sweeper M6 adds) without waiting out a real
// grant: an already-expired active row is torn down on the next pass.
func TestWebhookExpiredGrantSwept(t *testing.T) {
	ctx := context.Background()
	_, st, _, _, _ := newWebhookStack(t, true)

	recv := newDeliveryReceiver()
	rs := httptest.NewTLSServer(recv)
	t.Cleanup(rs.Close)

	acct, streamID, _ := streamWithSource(t, st, "github")
	now := time.Now()
	if err := st.UpsertWebhookSubscription(ctx, &store.WebhookSubscription{
		ID:           "sub_expired",
		OwnerAccount: acct.ID,
		StreamID:     streamID,
		URL:          rs.URL,
		EventName:    "github.webhook",
		Arguments:    string(pollArgs(streamID)),
		Secret:       testWhsec(t),
		Status:       store.WebhookSubActive,
		ExpiresAt:    now.Add(-time.Hour),
		CreatedAt:    now,
		UpdatedAt:    now,
	}); err != nil {
		t.Fatalf("upsert expired grant: %v", err)
	}

	waitFor(t, 2*time.Second, "the expired grant swept", func() bool {
		_, err := st.GetWebhookSubscriptionByKey(ctx, acct.ID, rs.URL, "github.webhook", string(pollArgs(streamID)))
		return errors.Is(err, store.ErrNotFound)
	})
	// Expiry is not revocation: no terminated envelope.
	if posts := recv.envelopePosts("terminated"); len(posts) != 0 {
		t.Fatalf("expiry emitted %d terminated envelopes", len(posts))
	}
}
