package bus

import (
	"context"
	"testing"
	"time"

	"github.com/typograph/notimux/internal/delivery"
)

// The delivery.Queue seam over JetStream durable pull consumers
// (ROADMAP.md §4, the M6 seam note): ordered fetch, Ack advancing the
// watermark, Nak-with-delay redelivery with attempt counts, create-only
// Ensure, and the watermark's OptStartSeq fallback.

func TestQueueRoundtrip(t *testing.T) {
	ctx := context.Background()
	b := testBus(t)
	const stream, sub = "strm_q1", "sub_round"

	if err := b.Ensure(ctx, stream, sub, 0); err != nil {
		t.Fatalf("ensure queue: %v", err)
	}
	mustAppend(t, b, stream, "evt_1", []byte("one"))
	mustAppend(t, b, stream, "evt_2", []byte("two"))

	dues, err := b.Fetch(ctx, stream, sub, 16)
	if err != nil {
		t.Fatalf("fetch: %v", err)
	}
	if len(dues) != 2 || dues[0].Seq() != 1 || dues[1].Seq() != 2 {
		t.Fatalf("dues: %+v %+v", dues[0], dues[1])
	}
	if dues[0].Attempts() != 1 {
		t.Fatalf("first attempt = %d", dues[0].Attempts())
	}
	for _, d := range dues {
		if err := d.Ack(ctx); err != nil {
			t.Fatalf("ack: %v", err)
		}
	}
	wm, err := b.Watermark(ctx, stream, sub)
	if err != nil || wm != 2 {
		t.Fatalf("watermark = %d, %v; want 2", wm, err)
	}
	if more, err := b.Fetch(ctx, stream, sub, 16); err != nil || len(more) != 0 {
		t.Fatalf("post-ack fetch: %v, %d dues", err, len(more))
	}

	// Remove: teardown is observable and repeatable.
	if err := b.Remove(ctx, stream, sub); err != nil {
		t.Fatalf("remove: %v", err)
	}
	if err := b.Remove(ctx, stream, sub); err != nil {
		t.Fatalf("remove twice: %v", err)
	}
	if wm, err := b.Watermark(ctx, stream, sub); err != nil || wm != 0 {
		t.Fatalf("post-remove watermark = %d, %v; want 0", wm, err)
	}
}

func TestQueueWatermarkFallsBackToStart(t *testing.T) {
	ctx := context.Background()
	b := testBus(t)
	const stream, sub = "strm_q2", "sub_start"

	// The grant begins after position 5: with no acks, that IS the
	// watermark — a fresh subscription's null-cursor semantics.
	if err := b.Ensure(ctx, stream, sub, 5); err != nil {
		t.Fatalf("ensure queue: %v", err)
	}
	wm, err := b.Watermark(ctx, stream, sub)
	if err != nil || wm != 5 {
		t.Fatalf("watermark = %d, %v; want 5", wm, err)
	}
}

func TestQueueNakRedeliversWithAttempts(t *testing.T) {
	ctx := context.Background()
	b := testBus(t)
	const stream, sub = "strm_q3", "sub_retry"

	_ = b.Ensure(ctx, stream, sub, 0)
	mustAppend(t, b, stream, "evt_1", []byte("one"))

	dues, err := b.Fetch(ctx, stream, sub, 16)
	if err != nil || len(dues) != 1 {
		t.Fatalf("fetch: %v, %d dues", err, len(dues))
	}
	if err := dues[0].Nak(ctx, 300*time.Millisecond); err != nil {
		t.Fatalf("nak: %v", err)
	}

	// Not due before the delay elapses — the immediate fetch waits at
	// most queueFetchWait (50ms), well under the 300ms redelivery.
	if early, err := b.Fetch(ctx, stream, sub, 16); err != nil || len(early) != 0 {
		t.Fatalf("pre-delay fetch: %v, %d dues", err, len(early))
	}

	// Due after, with attempts = 2 — the broker counted the handouts.
	deadline := time.Now().Add(5 * time.Second)
	for {
		again, err := b.Fetch(ctx, stream, sub, 16)
		if err == nil && len(again) == 1 {
			if again[0].Attempts() != 2 {
				t.Fatalf("redelivery attempts = %d, want 2", again[0].Attempts())
			}
			if err := again[0].Ack(ctx); err != nil {
				t.Fatalf("ack: %v", err)
			}
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("naked due never redelivered (last: %v, %d)", err, len(again))
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func TestQueueEnsureIsCreateOnly(t *testing.T) {
	ctx := context.Background()
	b := testBus(t)
	const stream, sub = "strm_q4", "sub_idem"

	_ = b.Ensure(ctx, stream, sub, 0)
	mustAppend(t, b, stream, "evt_1", []byte("one"))
	mustAppend(t, b, stream, "evt_2", []byte("two"))

	dues, err := b.Fetch(ctx, stream, sub, 16)
	if err != nil || len(dues) != 2 {
		t.Fatalf("fetch: %v, %d", err, len(dues))
	}
	// Ack the first; the second stays in flight (unacked within AckWait,
	// so not redeliverable) — then a re-subscribe calls Ensure with a
	// different start position.
	if err := dues[0].Ack(ctx); err != nil {
		t.Fatalf("ack: %v", err)
	}
	if err := b.Ensure(ctx, stream, sub, 99); err != nil {
		t.Fatalf("re-ensure: %v", err)
	}

	// The consumer was not re-pointed: it still delivers what the
	// stream appends next — its delivered position and pending set are
	// the truth (the seam contract). A consumer re-created at 99 would
	// never see seq 3.
	mustAppend(t, b, stream, "evt_3", []byte("three"))
	deadline := time.Now().Add(5 * time.Second)
	for {
		again, err := b.Fetch(ctx, stream, sub, 16)
		if err == nil && len(again) == 1 && again[0].Seq() == 3 {
			if err := again[0].Ack(ctx); err != nil {
				t.Fatalf("ack 3: %v", err)
			}
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("post-re-ensure append lost: %v, %+v", err, again)
		}
		time.Sleep(20 * time.Millisecond)
	}
	wm, _ := b.Watermark(ctx, stream, sub)
	if wm != 1 {
		t.Fatalf("watermark = %d, want 1 (the acked prefix; seq 2 is in flight)", wm)
	}
}

// TestQueueImplementsSeam is the compile-time contract, restated where
// the seam's production twin lives.
var _ delivery.Queue = (*Bus)(nil)
