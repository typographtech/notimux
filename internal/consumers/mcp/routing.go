// The Streamable HTTP routing-header rule (SEP-3415, "Routing
// Headers", graded by the official conformance suite over raw POSTs):
// an events/poll, events/stream, events/subscribe or
// events/unsubscribe request carries the `Mcp-Name` header, and the
// header must equal params.name. Missing or mismatched is HTTP 400
// Bad Request with HeaderMismatch (-32020). events/list has no
// params.name and is exempt.
//
// The go-sdk does not validate extension routing headers, and the spec
// puts the 400 on the HTTP layer — only a wrapper ahead of the SDK
// handler can answer it. Draft-era clients that omit the header (the
// OpenCode 2.4.5 flow predates this Final rule) are refused here; the
// manual-test plan already schedules an OpenCode re-test against M7.
package mcp

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"time"
)

const (
	mcpNameHeader      = "Mcp-Name"
	codeHeaderMismatch = -32020
)

// routedEventMethods are the four the routing rule covers.
var routedEventMethods = map[string]bool{
	eventsMethodPoll:        true,
	eventsMethodStream:      true,
	eventsMethodSubscribe:   true,
	eventsMethodUnsubscribe: true,
}

// routingEventName extracts (method, params.name) from one JSON-RPC
// request object — for the guard and for test transports that inject
// the header faithfully.
func routingEventName(body []byte) (method, name string, ok bool) {
	var probe struct {
		Method string `json:"method"`
		Params struct {
			Name string `json:"name"`
		} `json:"params"`
	}
	if err := json.Unmarshal(body, &probe); err != nil {
		return "", "", false
	}
	return probe.Method, probe.Params.Name, true
}

// bodyReadTimeout bounds how long a POST body may take to arrive.
// Bytes are capped separately. A var so tests can shorten it.
var bodyReadTimeout = 30 * time.Second

// routingHeaderGuard enforces the rule ahead of the SDK handler.
// A POST body is read under a deadline that is cleared once the body
// is buffered: a long-lived stream must not inherit it.
func (s *Server) routingHeaderGuard(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			next.ServeHTTP(w, r)
			return
		}
		// A deadline that cannot be armed must not refuse the request.
		rc := http.NewResponseController(w)
		if err := rc.SetReadDeadline(time.Now().Add(bodyReadTimeout)); err != nil && s.opts.Logger != nil {
			s.opts.Logger.Warn("body read deadline unavailable", "err", err)
		}
		body, err := io.ReadAll(io.LimitReader(r.Body, 1<<20))
		if err != nil {
			// Unreadable: let the SDK answer this better than we can.
			// The deadline stays armed: the body was not buffered.
			next.ServeHTTP(w, r)
			return
		}
		// The body is buffered. Clear the deadline before the handler:
		// a long-lived stream must not inherit it.
		if err := rc.SetReadDeadline(time.Time{}); err != nil && s.opts.Logger != nil {
			s.opts.Logger.Warn("body read deadline clear failed", "err", err)
		}
		r.Body = io.NopCloser(bytes.NewReader(body))
		r.ContentLength = int64(len(body))

		// A single object or a batch — the rule holds per member.
		var members []json.RawMessage
		trimmed := bytes.TrimSpace(body)
		if len(trimmed) > 0 && trimmed[0] == '[' {
			if err := json.Unmarshal(trimmed, &members); err != nil {
				next.ServeHTTP(w, r)
				return
			}
		} else {
			members = []json.RawMessage{trimmed}
		}
		for _, m := range members {
			method, name, ok := routingEventName(m)
			if !ok || !routedEventMethods[method] {
				continue
			}
			if r.Header.Get(mcpNameHeader) != name || name == "" {
				var probe struct {
					ID json.RawMessage `json:"id"`
				}
				_ = json.Unmarshal(m, &probe)
				id := "null"
				if len(probe.ID) > 0 {
					id = string(probe.ID)
				}
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusBadRequest)
				_, _ = fmt.Fprintf(w,
					`{"jsonrpc":"2.0","id":%s,"error":{"code":%d,"message":"HeaderMismatch","data":{"detail":"Mcp-Name header must match params.name"}}}`+"\n",
					id, codeHeaderMismatch)
				return
			}
		}
		next.ServeHTTP(w, r)
	})
}
