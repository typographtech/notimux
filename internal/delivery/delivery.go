// Package delivery defines the webhook delivery engine's broker-facing
// interface (ROADMAP.md §4, the delivery seam, decided 2026-12-07): the
// Queue is implemented by the bus over JetStream durable consumers, and
// by a memtest in-memory twin for tests. core.Log stays pure — the spine
// knows nothing of consumers; only the MCP consumer touches a Queue.
//
// The mapping to the spec's delivery model (SEP-3415, webhook mode):
// a durable pull consumer per subscription IS the retry queue — its
// ack floor is the safe-to-persist watermark, its pending set is the
// in-flight events, Ack finishes a delivery (success or abandonment),
// and Nak-with-delay is the retry backoff. notimux never implements a
// queue; the broker owns it.
package delivery

import (
	"context"
	"time"

	"github.com/typograph/notimux/internal/core"
)

// Due is one delivery attempt handed to the engine: an envelope pulled
// from a subscription's queue, with its attempt count (1 = first) and
// the primitives to finish it.
type Due interface {
	// Seq is the envelope's per-stream position.
	Seq() int64
	// Envelope is the stored envelope to deliver.
	Envelope() core.Envelope
	// Attempts is how many times this event has been delivered, 1 = first.
	Attempts() int64
	// Ack finishes the delivery — success or abandonment — advancing the
	// subscription's watermark past it.
	Ack(ctx context.Context) error
	// Nak schedules a redelivery after delay; the broker owns the timer.
	Nak(ctx context.Context, delay time.Duration) error
}

// Queue is the per-subscription delivery state the engine drives.
// Implementations are idempotent per (streamID, subID) and safe for
// concurrent use.
type Queue interface {
	// Ensure provisions delivery for a subscription starting after the
	// given log position (a null-cursor subscribe passes the current
	// tail). An existing subscription is left alone — its pending set
	// and ack floor are the truth; the start position applies only at
	// creation.
	Ensure(ctx context.Context, streamID, subID string, after int64) error
	// Fetch returns up to max deliveries ready for an attempt now.
	// An empty result is the common case and must be cheap.
	Fetch(ctx context.Context, streamID, subID string, max int) ([]Due, error)
	// Watermark is the safe-to-persist position: everything at or before
	// it is acknowledged or abandoned. With no deliveries yet it is the
	// position delivery began after.
	Watermark(ctx context.Context, streamID, subID string) (int64, error)
	// Remove tears the subscription's delivery state down.
	Remove(ctx context.Context, streamID, subID string) error
}
