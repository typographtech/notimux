// The MCP Events consumer, webhook-out mode (M6 of ROADMAP.md §6):
// events/subscribe and events/unsubscribe. A subscription is a finite
// grant keyed on (principal, callback URL, event type, canonical
// arguments); the whsec_ secret is client-supplied; the callback
// proves liveness once per (principal, URL) through the signed
// challenge/echo handshake; deliveries themselves are Standard-
// Webhooks-signed POSTs made by the engine (webhook.go).
//
// M7 conformance pins the exact wire names this file guesses at:
// ttlSeconds as the TTL parameter and the terminated/gap envelope
// shapes. The guesses are recorded here in advance so a conformance
// diff is a deliberate edit, not a surprise.
package mcp

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/modelcontextprotocol/go-sdk/jsonrpc"
	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/typograph/notimux/internal/auth"
	"github.com/typograph/notimux/internal/delivery"
	"github.com/typograph/notimux/internal/store"
)

const (
	eventsMethodSubscribe   = "events/subscribe"
	eventsMethodUnsubscribe = "events/unsubscribe"

	// codeCallbackEndpoint is the spec's CallbackEndpointError.
	codeCallbackEndpoint = -32027
)

// TTL bounds: finite grants only — no-expiry is a deliberate non-goal
// (ROADMAP.md §6, matching the TS reference engine's punt). Rejected
// values error rather than clamp: silent policy changes to a security
// grant are the wrong kind of quiet.
const (
	minSubscribeTTL      = time.Minute
	defaultSubscribeTTL  = 7 * 24 * time.Hour
	maxSubscribeTTL      = 30 * 24 * time.Hour
	verificationCacheTTL = 24 * time.Hour
	verificationTimeout  = 10 * time.Second
)

// SubscribeEventsParams per the spec: name + arguments identify the
// subscription (same identity as poll/stream); url and secret are the
// webhook-out delivery target and its client-supplied signing key;
// ttlSeconds bounds the grant.
type SubscribeEventsParams struct {
	mcp.ParamsBase
	Name       string          `json:"name"`
	Arguments  json.RawMessage `json:"arguments,omitempty"`
	URL        string          `json:"url"`
	Secret     string          `json:"secret"`
	TtlSeconds *int64          `json:"ttlSeconds,omitempty"`
}

// DeliveryStatus is the subscription's visible state — categorical
// errors only, never response bytes (ROADMAP.md §6, no oracle). It
// rides the subscribe result; the idempotent re-subscribe doubles as
// its read path.
type DeliveryStatus struct {
	Active         bool       `json:"active"`
	ExpiresAt      time.Time  `json:"expiresAt"`
	LastDeliveryAt *time.Time `json:"lastDeliveryAt,omitempty"`
	LastError      *string    `json:"lastError,omitempty"`
}

// SubscribeEventsResult per the spec; resultType "complete" explicit
// (see ListEventsResult).
type SubscribeEventsResult struct {
	mcp.ResultBase
	ResultType     string         `json:"resultType"`
	ID             string         `json:"id"`
	DeliveryStatus DeliveryStatus `json:"deliveryStatus"`
}

// UnsubscribeEventsParams resolves by the subscription identity key —
// the same tuple subscribe upserts on.
type UnsubscribeEventsParams struct {
	mcp.ParamsBase
	Name      string          `json:"name"`
	Arguments json.RawMessage `json:"arguments,omitempty"`
	URL       string          `json:"url"`
}

// UnsubscribeEventsResult per the spec.
type UnsubscribeEventsResult struct {
	mcp.ResultBase
	ResultType string `json:"resultType"`
	ID         string `json:"id"`
}

// registerEventsSubscribe wires the webhook-out methods. Registered
// only when Options.Queue is set — a server without a delivery queue
// answers -32601 rather than pretending.
func (s *Server) registerEventsSubscribe() {
	mcp.AddReceivingCustomMethod(s.sdk, eventsMethodSubscribe,
		func(ctx context.Context, _ *mcp.ServerSession, params *SubscribeEventsParams) (*SubscribeEventsResult, error) {
			return s.subscribe(ctx, params)
		})

	mcp.AddReceivingCustomMethod(s.sdk, eventsMethodUnsubscribe,
		func(ctx context.Context, _ *mcp.ServerSession, params *UnsubscribeEventsParams) (*UnsubscribeEventsResult, error) {
			return s.unsubscribe(ctx, params)
		})
}

// canonicalArguments re-marshals the subscription arguments through a
// struct, so key order and whitespace can never split one logical
// subscription into two registry rows.
func canonicalArguments(raw json.RawMessage, _ eventType) (pollArguments, string, error) {
	var args pollArguments
	if len(raw) == 0 {
		return pollArguments{}, "", errInvalidParams("arguments are required")
	}
	if err := json.Unmarshal(raw, &args); err != nil || args.Stream == "" {
		return pollArguments{}, "", errInvalidParams("arguments.stream is required")
	}
	canon, err := json.Marshal(args)
	if err != nil {
		return pollArguments{}, "", errInvalidParams("arguments are not canonicalizable")
	}
	return args, string(canon), nil
}

func (s *Server) subscribe(ctx context.Context, params *SubscribeEventsParams) (*SubscribeEventsResult, error) {
	if s.opts.Queue == nil {
		return nil, errInternal("webhook delivery is not enabled on this server")
	}
	// Same bar as poll (delivery-time re-checks come with the engine).
	owner, err := s.principal(ctx, nil)
	if err != nil {
		return nil, errForbidden("no authenticated principal")
	}
	et, ok := lookupEventType(params.Name)
	if !ok {
		return nil, errNotFoundEvent(params.Name)
	}
	args, canon, err := canonicalArguments(params.Arguments, et)
	if err != nil {
		return nil, err
	}
	st, err := s.opts.Store.GetStream(ctx, args.Stream)
	if err != nil || st.OwnerAccount != owner.ID {
		return nil, errForbidden("no such stream")
	}
	if et.source != "" && st.Source != et.source {
		return nil, errForbidden("event type does not serve this stream's source")
	}

	if _, err := delivery.ValidateURL(params.URL); err != nil {
		return nil, errInvalidParams("url: " + err.Error())
	}
	secret, err := delivery.DecodeSecret(params.Secret)
	if err != nil {
		return nil, errInvalidParams("secret: " + err.Error())
	}

	ttl := defaultSubscribeTTL
	if params.TtlSeconds != nil {
		ttl = time.Duration(*params.TtlSeconds) * time.Second
		if ttl < minSubscribeTTL || ttl > maxSubscribeTTL {
			return nil, errInvalidParams("ttlSeconds must be between 60 and 2592000 seconds")
		}
	}

	now := time.Now()
	// The per-(principal, url) verification cache (spec): a callback
	// proven live recently spares the re-subscribe the handshake.
	// Trust assumption (M6 review, recorded): the cache proves endpoint
	// reachability FOR THE PRINCIPAL, nothing about any subscription's
	// secret — a compromised or rotated secret on one subscription
	// does NOT force re-verification of the URL for the principal's
	// other subscriptions. That is sound because the same client
	// supplied both the URL and the secret, and every delivery is
	// signed under the secret the receiver chose for itself — the
	// handshake's only job is "this URL is live and answers."
	verified, err := s.opts.Store.WebhookVerifiedWithin(ctx, owner.ID, params.URL, verificationCacheTTL)
	if err != nil {
		return nil, errInternal("verification cache unavailable")
	}
	status := store.WebhookSubPending
	if verified {
		status = store.WebhookSubActive
	}

	// Idempotent upsert: the identity key survives, a fresh secret and
	// TTL take effect, and the row's pre-existing id is kept.
	id, err := auth.NewID("sub")
	if err != nil {
		return nil, errInternal("id mint failed")
	}
	sub := store.WebhookSubscription{
		ID:           id,
		OwnerAccount: owner.ID,
		StreamID:     args.Stream,
		URL:          params.URL,
		EventName:    et.Name,
		Arguments:    canon,
		Secret:       params.Secret,
		Status:       status,
		ExpiresAt:    now.Add(ttl),
		CreatedAt:    now,
		UpdatedAt:    now,
	}
	if err := s.opts.Store.UpsertWebhookSubscription(ctx, &sub); err != nil {
		return nil, errInternal("subscription store unavailable")
	}

	if !verified {
		if err := s.verifyCallback(ctx, sub, secret); err != nil {
			// The spec: a failed verification leaves no subscription
			// behind.
			_ = s.opts.Store.DeleteWebhookSubscription(ctx, sub.ID)
			return nil, errCallbackEndpoint(callbackReason(err))
		}
		if err := s.opts.Store.SetWebhookSubscriptionStatus(ctx, sub.ID, store.WebhookSubActive); err != nil {
			return nil, errInternal("subscription store unavailable")
		}
		sub.Status = store.WebhookSubActive
	}

	// The grant starts at the current tail — subscribe carries no
	// cursor; the queue's null-cursor semantics (a null cursor starts
	// from now) apply. An existing consumer keeps its state (the seam
	// contract), so a re-subscribe never rewinds or duplicates.
	tail, err := s.log().Tail(ctx, args.Stream)
	if err != nil {
		return nil, errInternal("log unavailable")
	}
	if err := s.opts.Queue.Ensure(ctx, args.Stream, sub.ID, tail); err != nil {
		return nil, errInternal("delivery queue unavailable")
	}

	s.opts.Logger.Info("webhook subscription upserted",
		"subscription_id", sub.ID,
		"stream_id", args.Stream,
		"owner_account", owner.ID,
		"event_name", et.Name,
		"expires_at", sub.ExpiresAt.Format(time.RFC3339),
	)

	return &SubscribeEventsResult{
		ResultType: "complete",
		ID:         sub.ID,
		DeliveryStatus: DeliveryStatus{
			Active:         sub.Status == store.WebhookSubActive,
			ExpiresAt:      sub.ExpiresAt,
			LastDeliveryAt: sub.LastDeliveryAt,
			LastError:      sub.LastError,
		},
	}, nil
}

// verifyCallback runs the handshake with its own timeout; a hanging
// receiver must not hold the subscribe call.
func (s *Server) verifyCallback(ctx context.Context, sub store.WebhookSubscription, secret []byte) error {
	vctx, cancel := context.WithTimeout(ctx, verificationTimeout)
	defer cancel()
	err := delivery.VerifyCallback(vctx, s.deliveryClient, sub.URL, sub.ID, secret)
	if err != nil {
		s.opts.Logger.Warn("webhook verification failed",
			"subscription_id", sub.ID,
			"owner_account", sub.OwnerAccount,
			"reason", callbackReason(err),
		)
		return err
	}
	return s.opts.Store.MarkWebhookVerified(ctx, sub.OwnerAccount, sub.URL, time.Now())
}

func (s *Server) unsubscribe(ctx context.Context, params *UnsubscribeEventsParams) (*UnsubscribeEventsResult, error) {
	if s.opts.Queue == nil {
		return nil, errInternal("webhook delivery is not enabled on this server")
	}
	owner, err := s.principal(ctx, nil)
	if err != nil {
		return nil, errForbidden("no authenticated principal")
	}
	et, ok := lookupEventType(params.Name)
	if !ok {
		return nil, errNotFoundEvent(params.Name)
	}
	_, canon, err := canonicalArguments(params.Arguments, et)
	if err != nil {
		return nil, err
	}

	// Same-key resolution, eager cleanup: the queue goes away with the
	// row, in the order that cannot strand a consumer.
	sub, err := s.opts.Store.DeleteWebhookSubscriptionByKey(ctx, owner.ID, params.URL, et.Name, canon)
	if err != nil {
		return nil, errNotFoundSubscription()
	}
	if err := s.opts.Queue.Remove(ctx, sub.StreamID, sub.ID); err != nil {
		return nil, errInternal("delivery queue unavailable")
	}
	s.opts.Logger.Info("webhook subscription removed",
		"subscription_id", sub.ID,
		"stream_id", sub.StreamID,
		"owner_account", owner.ID,
	)
	return &UnsubscribeEventsResult{ResultType: "complete", ID: sub.ID}, nil
}

// callbackReason maps handshake failures to categorical strings — no
// response bytes, no address material beyond the class of failure.
func callbackReason(err error) string {
	switch {
	case errors.Is(err, delivery.ErrBlockedIP):
		return "callback address blocked"
	case errors.Is(err, delivery.ErrUnresolvable):
		return "callback address unresolvable"
	case errors.Is(err, delivery.ErrNotHTTPS), errors.Is(err, delivery.ErrBadURL):
		return "callback url invalid"
	case errors.Is(err, delivery.ErrEndpointUnreachable):
		return "callback unreachable"
	case errors.Is(err, delivery.ErrEndpointRejected):
		return "callback rejected the handshake"
	case errors.Is(err, delivery.ErrChallengeMismatch):
		return "challenge mismatch"
	default:
		return "callback verification failed"
	}
}

func errNotFoundSubscription() error {
	return &jsonrpc.Error{Code: codeNotFound, Message: "NotFound", Data: rawJSON(map[string]string{"kind": "subscription"})}
}

func errCallbackEndpoint(reason string) error {
	return &jsonrpc.Error{
		Code:    codeCallbackEndpoint,
		Message: "CallbackEndpointError",
		Data:    rawJSON(map[string]string{"reason": reason}),
	}
}
