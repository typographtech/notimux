package bus

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	"github.com/typograph/notimux/internal/core"
	"github.com/typograph/notimux/internal/delivery"
)

// The delivery.Queue twin over JetStream durable pull consumers
// (ROADMAP.md §4, the delivery seam): one consumer per (stream,
// subscription) IS the subscription's retry queue — the broker owns the
// pending set, the redelivery timer (NakWithDelay), and the give-up
// bound (MaxDeliver); the ack floor is the spec's safe-to-persist
// watermark. notimux never implements a queue; this file only names the
// mapping.
var _ delivery.Queue = (*Bus)(nil)

const (
	// webhookConsumerPrefix namespaces webhook-out consumers inside
	// each JetStream stream.
	webhookConsumerPrefix = "whk-"

	// queueAckWait bounds a delivery attempt before the broker treats
	// it as lost and redelivers on its own. The engine always Acks or
	// Naks within one HTTP timeout, so the broker timer is a crash
	// backstop, not the retry path.
	queueAckWait = 90 * time.Second

	// queueMaxDeliver pairs with the engine's backoff table to bound
	// per-event retry (ROADMAP.md §11 M6: 3–5 attempts / 10–15 min).
	// At MaxDeliver the broker drops the message from pending without
	// an ack — the watermark does not advance, which is how the engine
	// sees the hole and emits a gap envelope.
	queueMaxDeliver = 5

	queueMaxAckPending = 256

	// queueFetchWait bounds an empty Fetch: short enough to keep a
	// sweep of many subscriptions responsive, long enough that a
	// just-appended envelope lands in the same engine pass. With many
	// subscriptions the serial worst case is subs × this wait — the
	// same pre-alpha trade readTick documents in the push engine.
	queueFetchWait = 50 * time.Millisecond
)

func webhookConsumerName(subID string) string { return webhookConsumerPrefix + subID }

// Ensure implements delivery.Queue. Provisioning is create-only: an
// existing consumer is the truth — its pending set and ack floor stay
// untouched (the seam contract, internal/delivery/delivery.go).
func (b *Bus) Ensure(ctx context.Context, streamID, subID string, after int64) error {
	s, err := b.ensure(ctx, streamID)
	if err != nil {
		return err
	}
	name := webhookConsumerName(subID)

	if _, err := s.Consumer(ctx, name); err == nil {
		return nil
	} else if !errors.Is(err, jetstream.ErrConsumerNotFound) {
		return fmt.Errorf("bus: delivery consumer %s: %w", subID, err)
	}

	start := uint64(1)
	if after >= 0 {
		start = uint64(after) + 1
	}
	if _, err := s.CreateConsumer(ctx, jetstream.ConsumerConfig{
		Name:          name,
		FilterSubject: subject(streamID),
		DeliverPolicy: jetstream.DeliverByStartSequencePolicy,
		OptStartSeq:   start,
		AckPolicy:     jetstream.AckExplicitPolicy,
		AckWait:       queueAckWait,
		MaxDeliver:    queueMaxDeliver,
		MaxAckPending: queueMaxAckPending,
	}); err != nil {
		// Lost a create race against a concurrent subscribe of the same
		// subscription: the other one owns the consumer state.
		if errors.Is(err, jetstream.ErrConsumerNameAlreadyInUse) {
			return nil
		}
		return fmt.Errorf("bus: ensure delivery consumer %s: %w", subID, err)
	}
	return nil
}

// Fetch implements delivery.Queue. A missing stream (deleted while
// subscriptions still reference it) and a missing consumer (teardown
// won the race) both read as empty — the engine's ownership re-check
// owns termination; this method owns queue mechanics only.
func (b *Bus) Fetch(ctx context.Context, streamID, subID string, max int) ([]delivery.Due, error) {
	if max <= 0 {
		return nil, nil
	}
	s, ok, err := b.lookup(ctx, streamID)
	if err != nil || !ok {
		return nil, err
	}
	c, err := s.Consumer(ctx, webhookConsumerName(subID))
	if err != nil {
		if errors.Is(err, jetstream.ErrConsumerNotFound) {
			return nil, nil
		}
		return nil, fmt.Errorf("bus: delivery consumer %s: %w", subID, err)
	}

	batch, err := c.Fetch(max, jetstream.FetchMaxWait(queueFetchWait))
	if err != nil {
		return nil, fmt.Errorf("bus: fetch deliveries for %s: %w", subID, err)
	}
	var dues []delivery.Due
	for msg := range batch.Messages() {
		var env core.Envelope
		if err := json.Unmarshal(msg.Data(), &env); err != nil {
			return nil, fmt.Errorf("bus: decode envelope for delivery: %w", err)
		}
		md, err := msg.Metadata()
		if err != nil {
			return nil, fmt.Errorf("bus: delivery metadata: %w", err)
		}
		env.Seq = int64(md.Sequence.Stream)
		dues = append(dues, &busDue{msg: msg, env: env, seq: env.Seq, attempts: int64(md.NumDelivered)})
	}
	// An expired max-wait is the common case (nothing to deliver), not
	// an error.
	if err := batch.Error(); err != nil && !errors.Is(err, nats.ErrTimeout) {
		return nil, fmt.Errorf("bus: fetch deliveries for %s: %w", subID, err)
	}
	return dues, nil
}

// Watermark implements delivery.Queue: the consumer's ack floor — the
// highest stream position everything at-or-below which is acknowledged
// or abandoned. With no acks yet, the position delivery began after
// (the consumer's OptStartSeq minus one), so a fresh subscription's
// watermark is its null-cursor semantics: the tail at subscribe time.
func (b *Bus) Watermark(ctx context.Context, streamID, subID string) (int64, error) {
	s, ok, err := b.lookup(ctx, streamID)
	if err != nil || !ok {
		return 0, err
	}
	c, err := s.Consumer(ctx, webhookConsumerName(subID))
	if err != nil {
		if errors.Is(err, jetstream.ErrConsumerNotFound) {
			return 0, nil
		}
		return 0, fmt.Errorf("bus: delivery consumer %s: %w", subID, err)
	}
	info, err := c.Info(ctx)
	if err != nil {
		return 0, fmt.Errorf("bus: delivery consumer info %s: %w", subID, err)
	}
	wm := int64(info.AckFloor.Stream)
	if start := int64(info.Config.OptStartSeq) - 1; start > wm {
		wm = start
	}
	return wm, nil
}

// Remove implements delivery.Queue. Removing a missing consumer is a
// no-op — the teardown order between row deletion and queue deletion
// must not matter.
func (b *Bus) Remove(ctx context.Context, streamID, subID string) error {
	err := b.js.DeleteConsumer(ctx, streamName(streamID), webhookConsumerName(subID))
	if err != nil && !errors.Is(err, jetstream.ErrConsumerNotFound) {
		return fmt.Errorf("bus: remove delivery consumer %s: %w", subID, err)
	}
	return nil
}

// busDue adapts a JetStream message to delivery.Due.
type busDue struct {
	msg      jetstream.Msg
	env      core.Envelope
	seq      int64
	attempts int64
}

func (d *busDue) Seq() int64              { return d.seq }
func (d *busDue) Envelope() core.Envelope { return d.env }
func (d *busDue) Attempts() int64         { return d.attempts }

func (d *busDue) Ack(context.Context) error { return d.msg.Ack() }

func (d *busDue) Nak(_ context.Context, delay time.Duration) error {
	return d.msg.NakWithDelay(delay)
}
