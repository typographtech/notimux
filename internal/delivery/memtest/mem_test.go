package memtest

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/typograph/notimux/internal/core"
	"github.com/typograph/notimux/internal/core/logtest"
)

func mustAppend(t *testing.T, log *logtest.Mem, streamID, eventID string) core.Envelope {
	t.Helper()
	env := &core.Envelope{
		StreamID:   streamID,
		EventID:    eventID,
		ReceivedAt: time.Now().UTC(),
		Blob:       []byte(`{"n":1}`),
	}
	if err := log.Append(context.Background(), env); err != nil {
		t.Fatalf("append: %v", err)
	}
	return *env
}

func fetchAll(t *testing.T, m *Mem, streamID, subID string, max int) []dueInfo {
	t.Helper()
	dues, err := m.Fetch(context.Background(), streamID, subID, max)
	if err != nil {
		t.Fatalf("fetch: %v", err)
	}
	out := make([]dueInfo, 0, len(dues))
	for _, d := range dues {
		out = append(out, dueInfo{Seq: d.Seq(), Attempts: d.Attempts(), EventID: d.Envelope().EventID})
	}
	return out
}

type dueInfo struct {
	Seq      int64
	Attempts int64
	EventID  string
}

func TestMemQueueDeliversInOrder(t *testing.T) {
	ctx := context.Background()
	log := logtest.NewMem()
	m := New(log)
	const stream, sub = "strm_a", "sub_1"

	if err := m.Ensure(ctx, stream, sub, 0); err != nil {
		t.Fatalf("ensure: %v", err)
	}
	mustAppend(t, log, stream, "evt_1")
	mustAppend(t, log, stream, "evt_2")
	mustAppend(t, log, stream, "evt_3")

	dues, err := m.Fetch(ctx, stream, sub, 16)
	if err != nil || len(dues) != 3 {
		t.Fatalf("fetch: %v, %d dues", err, len(dues))
	}
	for i, d := range dues {
		if d.Seq() != int64(i+1) || d.Attempts() != 1 {
			t.Fatalf("due %d = seq %d attempts %d, want seq %d attempts 1", i, d.Seq(), d.Attempts(), i+1)
		}
	}

	// A due handed out is in flight, not re-handed (the AckWait guard).
	if again, err := m.Fetch(ctx, stream, sub, 16); err != nil || len(again) != 0 {
		t.Fatalf("in-flight dues re-handed: %v, %d", err, len(again))
	}

	// Ack the fetched dues → the watermark is the tail, nothing remains.
	for _, d := range dues {
		if err := d.Ack(ctx); err != nil {
			t.Fatalf("ack: %v", err)
		}
	}
	wm, err := m.Watermark(ctx, stream, sub)
	if err != nil || wm != 3 {
		t.Fatalf("watermark = %d, %v; want 3", wm, err)
	}
	if left := fetchAll(t, m, stream, sub, 16); len(left) != 0 {
		t.Fatalf("dues remain after ack: %+v", left)
	}
}

func TestMemQueueNakRedeliversWithAttempts(t *testing.T) {
	ctx := context.Background()
	log := logtest.NewMem()
	m := New(log)
	const stream, sub = "strm_b", "sub_1"

	_ = m.Ensure(ctx, stream, sub, 0)
	mustAppend(t, log, stream, "evt_1")

	dues, err := m.Fetch(ctx, stream, sub, 16)
	if err != nil || len(dues) != 1 {
		t.Fatalf("fetch: %v, %d dues", err, len(dues))
	}
	if err := dues[0].Nak(ctx, 20*time.Millisecond); err != nil {
		t.Fatalf("nak: %v", err)
	}

	// Not due before the delay; due after, with attempts=2.
	if early, err := m.Fetch(ctx, stream, sub, 16); err != nil || len(early) != 0 {
		t.Fatalf("naked due re-handed before its delay: %v, %d", err, len(early))
	}
	deadline := time.Now().Add(2 * time.Second)
	for {
		if due, err := m.Fetch(ctx, stream, sub, 16); err == nil && len(due) == 1 {
			if due[0].Attempts() != 2 {
				t.Fatalf("redelivery attempts = %d, want 2", due[0].Attempts())
			}
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("naked due never redelivered")
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func TestMemQueueGiveUpAtMaxDeliver(t *testing.T) {
	ctx := context.Background()
	log := logtest.NewMem()
	m := New(log)
	const stream, sub = "strm_c", "sub_1"

	_ = m.Ensure(ctx, stream, sub, 0)
	mustAppend(t, log, stream, "evt_1")

	// Five handouts, five Naks — then the event is never handed out
	// again, exactly as the broker stops at MaxDeliver.
	for want := int64(1); want <= MaxDeliver; want++ {
		dues, err := m.Fetch(ctx, stream, sub, 16)
		if err != nil || len(dues) != 1 {
			t.Fatalf("attempt %d fetch: %v, %d dues", want, err, len(dues))
		}
		if dues[0].Attempts() != want {
			t.Fatalf("attempt %d: Attempts() = %d", want, dues[0].Attempts())
		}
		if err := dues[0].Nak(ctx, time.Millisecond); err != nil {
			t.Fatalf("nak: %v", err)
		}
		time.Sleep(3 * time.Millisecond)
	}
	time.Sleep(5 * time.Millisecond)
	if beyond := fetchAll(t, m, stream, sub, 16); len(beyond) != 0 {
		t.Fatalf("event handed out beyond MaxDeliver: %+v", beyond)
	}
	// Never acked: the watermark does not advance — the hole stays
	// visible, which is how the engine detects a gap.
	wm, _ := m.Watermark(ctx, stream, sub)
	if wm != 0 {
		t.Fatalf("watermark = %d, want 0 (unacked give-up leaves the hole)", wm)
	}
}

func TestMemQueueWatermarkSeedsFromAfter(t *testing.T) {
	ctx := context.Background()
	log := logtest.NewMem()
	m := New(log)
	const stream, sub = "strm_d", "sub_1"

	if err := m.Ensure(ctx, stream, sub, 7); err != nil {
		t.Fatalf("ensure: %v", err)
	}
	wm, err := m.Watermark(ctx, stream, sub)
	if err != nil || wm != 7 {
		t.Fatalf("watermark = %d, %v; want 7 (the position delivery began after)", wm, err)
	}
}

func TestMemQueueAckFloorIsContiguous(t *testing.T) {
	ctx := context.Background()
	log := logtest.NewMem()
	m := New(log)
	const stream, sub = "strm_e", "sub_1"

	_ = m.Ensure(ctx, stream, sub, 0)
	mustAppend(t, log, stream, "evt_1")
	mustAppend(t, log, stream, "evt_2")
	mustAppend(t, log, stream, "evt_3")

	dues, err := m.Fetch(ctx, stream, sub, 16)
	if err != nil || len(dues) != 3 {
		t.Fatalf("fetch: %v, %d", err, len(dues))
	}
	// Ack out of order: 3, then 1. The floor advances only over the
	// contiguous acked prefix — 3 alone moves nothing; 1 moves the
	// floor to 1; 2 closes the gap and takes it to 3.
	if err := dues[2].Ack(ctx); err != nil {
		t.Fatalf("ack 3: %v", err)
	}
	wm, _ := m.Watermark(ctx, stream, sub)
	if wm != 0 {
		t.Fatalf("watermark jumped an unacked gap: %d", wm)
	}
	if err := dues[0].Ack(ctx); err != nil {
		t.Fatalf("ack 1: %v", err)
	}
	wm, _ = m.Watermark(ctx, stream, sub)
	if wm != 1 {
		t.Fatalf("watermark = %d, want 1 (everything up to 1 is acked)", wm)
	}
	if err := dues[1].Ack(ctx); err != nil {
		t.Fatalf("ack 2: %v", err)
	}
	wm, _ = m.Watermark(ctx, stream, sub)
	if wm != 3 {
		t.Fatalf("watermark = %d, want 3", wm)
	}
}

func TestMemQueueRemoveAndIsolation(t *testing.T) {
	ctx := context.Background()
	log := logtest.NewMem()
	m := New(log)
	const stream = "strm_f"

	_ = m.Ensure(ctx, stream, "sub_1", 0)
	_ = m.Ensure(ctx, stream, "sub_2", 0)
	mustAppend(t, log, stream, "evt_1")

	if err := m.Remove(ctx, stream, "sub_1"); err != nil {
		t.Fatalf("remove: %v", err)
	}
	if left := fetchAll(t, m, stream, "sub_1", 16); len(left) != 0 {
		t.Fatalf("removed subscription still delivers: %+v", left)
	}
	if other := fetchAll(t, m, stream, "sub_2", 16); len(other) != 1 {
		t.Fatalf("sibling subscription disturbed by Remove: %+v", other)
	}
}

// TestMemQueueRespectsGrantStart pins the seam contract at the position
// it was violated (M6 review): a grant beginning after position N must
// never hand out positions ≤ N. Every engine test subscribed on empty
// streams, so the zero-value bug was invisible until the audit.
func TestMemQueueRespectsGrantStart(t *testing.T) {
	ctx := context.Background()
	log := logtest.NewMem()
	m := New(log)
	const stream, sub = "strm_start", "sub_1"

	for i := 1; i <= 5; i++ {
		mustAppend(t, log, stream, fmt.Sprintf("evt_%d", i))
	}
	if err := m.Ensure(ctx, stream, sub, 3); err != nil {
		t.Fatalf("ensure: %v", err)
	}

	dues := fetchAll(t, m, stream, sub, 16)
	if len(dues) != 2 || dues[0].Seq != 4 || dues[1].Seq != 5 {
		t.Fatalf("dues = %+v, want exactly [4 5] — pre-grant positions leaked", dues)
	}
}

// TestMemQueueNakAfterRemoveIsSafe pins the twin's error parity: the
// broker answers Nak-on-a-removed-subscription with an error the engine
// tolerates; the twin must not panic where production errors.
func TestMemQueueNakAfterRemoveIsSafe(t *testing.T) {
	ctx := context.Background()
	log := logtest.NewMem()
	m := New(log)
	const stream, sub = "strm_nakgone", "sub_1"

	_ = m.Ensure(ctx, stream, sub, 0)
	mustAppend(t, log, stream, "evt_1")
	dues, err := m.Fetch(ctx, stream, sub, 16)
	if err != nil || len(dues) != 1 {
		t.Fatalf("fetch: %v, %d dues", err, len(dues))
	}
	if err := m.Remove(ctx, stream, sub); err != nil {
		t.Fatalf("remove: %v", err)
	}
	// Must neither panic nor error.
	if err := dues[0].Nak(ctx, time.Millisecond); err != nil {
		t.Fatalf("nak after remove: %v", err)
	}
	if err := dues[0].Ack(ctx); err != nil {
		t.Fatalf("ack after remove: %v", err)
	}
}
