// Package delivery is the webhook-out machinery beside the event log:
// the per-subscription [Queue], Standard Webhooks signing, and the
// callback guard.
//
// A [Queue] implementation owns retry state. This package does not
// store events, and core.Log has no subscription state.
package delivery

import (
	"context"
	"time"

	"github.com/typograph/notimux/internal/core"
)

// Due is one queue entry handed to the engine.
type Due interface {
	// Seq is the envelope's position.
	Seq() int64
	// Envelope is the envelope to deliver.
	Envelope() core.Envelope
	// Attempts is how many times this entry has been handed out, starting at 1.
	Attempts() int64
	// Ack finishes the entry, whether the delivery succeeded or was abandoned.
	Ack(ctx context.Context) error
	// Nak asks the broker to redeliver after delay. The broker owns the timer.
	Nak(ctx context.Context, delay time.Duration) error
}

// Queue is the per-subscription delivery state the engine drives.
// Implementations are safe for concurrent use.
type Queue interface {
	// Ensure creates delivery for a subscription starting after the
	// given log position. An existing subscription is left alone,
	// including its start position.
	Ensure(ctx context.Context, streamID, subID string, after int64) error
	// Fetch returns up to max deliveries ready for an attempt now.
	// An empty result must be cheap.
	Fetch(ctx context.Context, streamID, subID string, max int) ([]Due, error)
	// Watermark is the safe-to-persist position: every position at or
	// before it is acknowledged or abandoned. Before any delivery, it
	// is the position Ensure started after.
	Watermark(ctx context.Context, streamID, subID string) (int64, error)
	// Remove tears down the subscription's delivery state.
	Remove(ctx context.Context, streamID, subID string) error
}
