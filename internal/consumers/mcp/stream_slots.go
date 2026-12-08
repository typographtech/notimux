package mcp

import (
	"sync"

	"github.com/modelcontextprotocol/go-sdk/jsonrpc"
)

// streamSlots counts live push streams per (principal, event type) —
// the per-type concurrency cap (ROADMAP §7; the conformance suite's
// -32025 quota row probes it via the events_conformance_quota
// control, which deliberately reports webhook.received — a DIFFERENT
// type than the scenarios' own probes, so the quota probe filling
// its type to the cap cannot crowd the spec's three-streams-stay-open
// MUST on another). Bounded by construction: an entry is deleted when
// its count reaches zero, so the map tracks only live streams.
type streamSlots struct {
	mu sync.Mutex
	m  map[string]int
}

func newStreamSlots() *streamSlots {
	return &streamSlots{m: make(map[string]int)}
}

func slotKey(principal, eventType string) string { return principal + "\x00" + eventType }

// take reports whether the principal has a free slot for the event
// type and, if so, holds one. The caller must release when the stream
// ends.
func (s *streamSlots) take(principal, eventType string, max int64) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	k := slotKey(principal, eventType)
	if s.m[k] >= int(max) {
		return false
	}
	s.m[k]++
	return true
}

// release frees a slot held by take — the stream ended (client
// cancel, error, or final frame; every exit path runs this defer).
func (s *streamSlots) release(principal, eventType string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	k := slotKey(principal, eventType)
	n := s.m[k] - 1
	if n <= 0 {
		delete(s.m, k)
	} else {
		s.m[k] = n
	}
}

// errResourceExhausted answers a per-principal limit with the spec's
// code and the limit named in data (SEP-3415: "a refusal for a quota
// names the quota"). Same shape the per-account stream-count cap
// speaks (ROADMAP §7).
func errResourceExhausted(limit string, max int64) error {
	return &jsonrpc.Error{
		Code:    -32025,
		Message: "ResourceExhausted",
		Data:    rawJSON(map[string]any{"limit": limit, "max": max}),
	}
}
