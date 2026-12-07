// The MCP Events consumer, poll mode (M4 of ROADMAP.md §6): events/list
// with the static catalog, and events/poll with cursors, hasMore/
// nextPollMs, maxAgeMs floors, truncated gaps, and delivery-time
// ownership re-checks. Push (events/stream) lands in M5 behind the fork;
// webhook-out (events/subscribe) in M6.
//
// Conformance note for M7: the extension's Streamable HTTP routing rule
// (Mcp-Name = params.name on events/* requests) is extension-specific;
// the go-sdk does not validate it for custom methods, so the check (and
// its draft-compat matrix) belongs to the M7 conformance pass.
package mcp

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"time"

	"github.com/modelcontextprotocol/go-sdk/jsonrpc"
	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/typograph/notimux/internal/core"
)

const (
	eventsMethodList = "events/list"
	eventsMethodPoll = "events/poll"
)

// Spec error codes (SEP-3415): NotFound and Forbidden are the two a
// poll client branches on. -32602 is standard JSON-RPC InvalidParams.
const (
	codeNotFound  = -32023
	codeForbidden = -32024
	codeInvalidP  = -32602
)

// Poll defaults and caps.
const (
	defaultMaxEvents = 100
	maxPollEvents    = 256
	defaultNextPoll  = 5000 // advisory; clients apply their own floor
)

// eventType binds a catalog name to the stream sources it serves.
// source "" is the untyped view: any stream.
type eventType struct {
	Name        string
	Description string
	source      string
}

// catalog is static — the server declares listChanged: false forever
// (ROADMAP.md §6).
var catalog = []eventType{
	{Name: "github.webhook", Description: "GitHub webhook deliveries on one of your streams", source: "github"},
	{Name: "stripe.webhook", Description: "Stripe webhook deliveries on one of your streams", source: "stripe"},
	{Name: "webhook.received", Description: "Raw deliveries on a stream, whatever its source", source: ""},
}

func lookupEventType(name string) (eventType, bool) {
	for _, et := range catalog {
		if et.Name == name {
			return et, true
		}
	}
	return eventType{}, false
}

// EventTypeInfo is one catalog entry (the events/list shape).
type EventTypeInfo struct {
	Name          string          `json:"name"`
	Description   string          `json:"description"`
	Delivery      []string        `json:"delivery"`
	InputSchema   json.RawMessage `json:"inputSchema"`
	PayloadSchema json.RawMessage `json:"payloadSchema"`
}

// ListEventsParams — events/list takes an optional pagination cursor
// (unused: the catalog is one page).
type ListEventsParams struct {
	mcp.ParamsBase
	Cursor string `json:"cursor,omitempty"`
}

// ListEventsResult — resultType "complete" rides explicitly: the SDK's
// automatic annotation covers only its own result types, and the spec
// requires it on every events result.
type ListEventsResult struct {
	mcp.ResultBase
	ResultType string          `json:"resultType"`
	Events     []EventTypeInfo `json:"events"`
	NextCursor string          `json:"nextCursor,omitempty"`
}

// pollArguments is the subscription argument set shared by all three
// event types: the required, unguessable stream ID.
type pollArguments struct {
	Stream string `json:"stream"`
}

// PollEventsParams per the spec: name + arguments identify the
// subscription; cursor is optional and nullable (absent == null);
// maxAgeMs bounds replay; maxEvents caps the batch.
type PollEventsParams struct {
	mcp.ParamsBase
	Name      string          `json:"name"`
	Arguments json.RawMessage `json:"arguments,omitempty"`
	Cursor    *string         `json:"cursor,omitempty"`
	MaxAgeMs  *int64          `json:"maxAgeMs,omitempty"`
	MaxEvents *int64          `json:"maxEvents,omitempty"`
}

// EventOccurrence — the poll response shape (ROADMAP.md §6 mapping:
// eventId, name from the catalog type, timestamp = ReceivedAt, data =
// {meta, body as parsed JSON or base64}). Poll occurrences carry no
// cursor; the response does.
type EventOccurrence struct {
	EventID   string         `json:"eventId"`
	Name      string         `json:"name"`
	Timestamp time.Time      `json:"timestamp"`
	Data      map[string]any `json:"data"`
}

// PollEventsResult per the spec; resultType "complete" explicit (see
// ListEventsResult).
type PollEventsResult struct {
	mcp.ResultBase
	ResultType string            `json:"resultType"`
	Events     []EventOccurrence `json:"events"`
	Cursor     string            `json:"cursor"`
	Truncated  bool              `json:"truncated"`
	HasMore    bool              `json:"hasMore"`
	NextPollMs int64             `json:"nextPollMs"`
}

// registerEvents wires the events/* custom methods. The methods are
// served whenever the MCP server runs; the capability advertisement
// (Options.AdvertiseEvents) controls discovery.
func (s *Server) registerEvents() {
	mcp.AddReceivingCustomMethod(s.sdk, eventsMethodList,
		func(context.Context, *mcp.ServerSession, *ListEventsParams) (*ListEventsResult, error) {
			// One page, no auth requirement of its own: the endpoint's
			// middleware already authenticated the session; subscribing
			// re-checks ownership on every poll.
			return &ListEventsResult{ResultType: "complete", Events: s.catalogInfo()}, nil
		})

	mcp.AddReceivingCustomMethod(s.sdk, eventsMethodPoll,
		func(ctx context.Context, _ *mcp.ServerSession, params *PollEventsParams) (*PollEventsResult, error) {
			return s.poll(ctx, params)
		})
}

func (s *Server) catalogInfo() []EventTypeInfo {
	types := make([]EventTypeInfo, 0, len(catalog))
	for _, et := range catalog {
		types = append(types, EventTypeInfo{
			Name:        et.Name,
			Description: et.Description,
			Delivery:    s.deliveryModes(),
			InputSchema: mustJSON(map[string]any{
				"type": "object",
				"properties": map[string]any{
					"stream": map[string]any{
						"type":        "string",
						"description": "ID of the notimux stream to watch (from create_stream)",
					},
				},
				"required": []string{"stream"},
			}),
			PayloadSchema: mustJSON(map[string]any{
				"type": "object",
				"properties": map[string]any{
					"meta": map[string]any{
						"type":        "object",
						"description": "transport headers recorded at ingestion",
					},
					"body": map[string]any{
						"type":        []string{"object", "string"},
						"description": "the upstream payload: parsed JSON when it parses, base64 otherwise",
					},
				},
			}),
		})
	}
	return types
}

// deliveryModes advertises what this server actually serves — the M2
// lesson, per mode: never advertise a delivery mode that answers
// -32601. Poll and push are always on; webhook-out rides its configured
// queue (Options.Queue), which production always wires.
func (s *Server) deliveryModes() []string {
	if s.opts.Queue != nil {
		return []string{"poll", "push", "webhook"}
	}
	return []string{"poll", "push"}
}

// poll implements events/poll: stateless, self-contained per the spec
// — the server holds no per-client state. The auth middleware carries
// the principal in ctx for every authenticated request to /mcp.
func (s *Server) poll(ctx context.Context, params *PollEventsParams) (*PollEventsResult, error) {
	// Authorization is re-checked on every delivery (ROADMAP.md §6): the
	// stream must still exist and still belong to the caller.
	owner, err := s.principal(ctx, nil)
	if err != nil {
		// The spec: unauthenticated webhook calls are Forbidden; we hold
		// poll to the same bar (the HTTP middleware already rejects
		// anonymous sessions — this is defense in depth).
		return nil, errForbidden("no authenticated principal")
	}

	et, ok := lookupEventType(params.Name)
	if !ok {
		return nil, errNotFoundEvent(params.Name)
	}

	var args pollArguments
	if len(params.Arguments) == 0 {
		return nil, errInvalidParams("arguments are required")
	}
	if err := json.Unmarshal(params.Arguments, &args); err != nil || args.Stream == "" {
		return nil, errInvalidParams("arguments.stream is required")
	}

	st, err := s.opts.Store.GetStream(ctx, args.Stream)
	if err != nil || st.OwnerAccount != owner.ID {
		// Foreign and deleted streams read identically (ROADMAP.md §7);
		// the spec's revoked-access code is Forbidden.
		return nil, errForbidden("no such stream")
	}
	if et.source != "" && st.Source != et.source {
		return nil, errForbidden("event type does not serve this stream's source")
	}

	maxEvents := int64(defaultMaxEvents)
	if params.MaxEvents != nil {
		if *params.MaxEvents < 1 {
			return nil, errInvalidParams("maxEvents must be positive")
		}
		if *params.MaxEvents > maxPollEvents {
			maxEvents = maxPollEvents
		} else {
			maxEvents = *params.MaxEvents
		}
	}

	var floor time.Time
	if params.MaxAgeMs != nil {
		if *params.MaxAgeMs < 0 {
			return nil, errInvalidParams("maxAgeMs must be non-negative")
		}
		if params.Cursor != nil {
			// maxAgeMs is ignored when the cursor is null: null already
			// means "now" (spec, Cursor Lifecycle).
			floor = time.Now().Add(-time.Duration(*params.MaxAgeMs) * time.Millisecond)
		} else {
			// Agent authors sometimes expect age filtering on the initial
			// poll; debug-level because it is spec-correct behavior, not
			// an error (M4 review).
			s.opts.Logger.Debug("maxAgeMs ignored: null cursor starts from now",
				"stream", args.Stream, "max_age_ms", *params.MaxAgeMs)
		}
	}

	// Position: a null cursor starts from now (the tail); a supplied
	// cursor must decode and must belong to this stream.
	var afterSeq int64
	truncated := false
	if params.Cursor == nil || *params.Cursor == "" {
		tail, err := s.log().Tail(ctx, args.Stream)
		if err != nil {
			return nil, errInternal("log unavailable")
		}
		afterSeq = tail
	} else {
		seq, err := decodePollCursor(*params.Cursor, args.Stream)
		if err != nil {
			return nil, errInvalidParams("invalid cursor")
		}
		afterSeq = seq
		// Retention gap: the client's position precedes what is still
		// retained. Reset to the oldest retained envelope and say so
		// (spec, Gaps and truncated).
		if oldest, ok, err := s.log().OldestSeq(ctx, args.Stream); err == nil && ok && afterSeq < oldest-1 {
			afterSeq = oldest - 1
			truncated = true
		}
	}

	// Fetch one extra so hasMore is known without a second round-trip;
	// events older than the maxAgeMs floor are discarded and counted.
	envs, err := s.log().Read(ctx, args.Stream, afterSeq, int(maxEvents)+1)
	if err != nil {
		return nil, errInternal("log unavailable")
	}

	occurrences := []EventOccurrence{}
	lastSeq := afterSeq
	discarded := 0
	for _, env := range envs {
		if !floor.IsZero() && env.ReceivedAt.Before(floor) {
			discarded++
			lastSeq = env.Seq // discarded events are consumed: the cursor advances past them
			continue
		}
		if int64(len(occurrences)) >= maxEvents {
			break // the overflow envelope is NOT consumed; the cursor stays behind it
		}
		occurrences = append(occurrences, occurrence(et.Name, env))
		lastSeq = env.Seq
	}
	if discarded > 0 {
		truncated = true
	}

	hasMore := int64(len(envs)) > maxEvents
	cursor := encodePollCursor(args.Stream, lastSeq)

	return &PollEventsResult{
		ResultType: "complete",
		Events:     occurrences,
		Cursor:     cursor,
		Truncated:  truncated,
		HasMore:    hasMore,
		NextPollMs: defaultNextPoll,
	}, nil
}

// occurrence maps an envelope to the wire shape (ROADMAP.md §6). The
// body stays raw goods: parsed JSON when it parses, base64 otherwise —
// identical for opaque or encrypted-forwarder streams.
func occurrence(name string, env core.Envelope) EventOccurrence {
	return EventOccurrence{
		EventID:   env.EventID,
		Name:      name,
		Timestamp: env.ReceivedAt,
		Data:      occurrenceData(env),
	}
}

// occurrenceData builds the occurrence's data map: {meta, body}.
func occurrenceData(env core.Envelope) map[string]any {
	data := map[string]any{}
	if len(env.Meta) > 0 {
		data["meta"] = env.Meta
	}
	if len(env.Blob) > 0 {
		var parsed any
		if err := json.Unmarshal(env.Blob, &parsed); err == nil {
			data["body"] = parsed
		} else {
			data["body"] = base64.StdEncoding.EncodeToString(env.Blob)
		}
	}
	return data
}

// pollCursor is the opaque client-held position: bound to its stream so
// a cursor cannot be replayed against another subscription.
type pollCursor struct {
	Stream string `json:"s"`
	Seq    int64  `json:"q"`
}

func encodePollCursor(stream string, seq int64) string {
	b, _ := json.Marshal(pollCursor{Stream: stream, Seq: seq})
	return base64.RawURLEncoding.EncodeToString(b)
}

func decodePollCursor(cursor, stream string) (int64, error) {
	b, err := base64.RawURLEncoding.DecodeString(cursor)
	if err != nil {
		return 0, err
	}
	var c pollCursor
	if err := json.Unmarshal(b, &c); err != nil {
		return 0, err
	}
	if c.Stream != stream || c.Seq < 0 {
		return 0, fmt.Errorf("cursor does not match this stream")
	}
	return c.Seq, nil
}

// Wire-error constructors (explicit JSON-RPC errors are preserved
// end-to-end by the SDK's custom-method machinery).
func errInvalidParams(msg string) error {
	return &jsonrpc.Error{Code: codeInvalidP, Message: "InvalidParams", Data: rawJSON(map[string]string{"detail": msg})}
}
func errNotFoundEvent(name string) error {
	return &jsonrpc.Error{
		Code:    codeNotFound,
		Message: "NotFound",
		Data:    rawJSON(map[string]string{"kind": "event", "name": name}),
	}
}
func errForbidden(msg string) error {
	return &jsonrpc.Error{Code: codeForbidden, Message: "Forbidden", Data: rawJSON(map[string]string{"reason": msg})}
}
func errInternal(msg string) error {
	return &jsonrpc.Error{Code: -32603, Message: "Internal error", Data: rawJSON(map[string]string{"detail": msg})}
}

func rawJSON(v any) json.RawMessage {
	b, _ := json.Marshal(v)
	return b
}

func mustJSON(v any) json.RawMessage {
	b, err := json.Marshal(v)
	if err != nil {
		panic(fmt.Sprintf("mcp: schema marshal: %v", err))
	}
	return b
}
