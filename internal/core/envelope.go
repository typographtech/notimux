// Package core defines the spine of notimux: the opaque Envelope contract,
// the durable per-stream Log that stores envelopes, and the account model.
// Nothing in this package knows about HTTP, MCP, or any particular upstream
// source (ROADMAP.md §2–§3).
package core

import "time"

// Envelope is the entire contract between ingest adapters, the log, and
// consumers. It is deliberately content-blind:
//
//   - Blob is raw delivery bytes. The core never parses it.
//   - Meta is transport metadata, recorded verbatim and never interpreted.
//     Its size is capped and its contents allowlisted per ingest adapter.
//
// Envelope evolution is additive only (ROADMAP.md §2, rule 6): new optional
// fields may be added; existing fields are never renamed, retyped, or
// removed.
type Envelope struct {
	// StreamID is the routing key: which stream the delivery belongs to.
	StreamID string `json:"stream_id"`

	// Seq is the per-stream position, assigned by the Log on Append and
	// rebuilt from log metadata on Read.
	Seq int64 `json:"seq"`

	// EventID is the dedup key: the upstream delivery ID when the transport
	// provides one, else server-minted. The only adapter-assigned field
	// (ROADMAP.md §2, rule 4).
	EventID string `json:"event_id"`

	// ReceivedAt is when notimux accepted the delivery.
	ReceivedAt time.Time `json:"received_at"`

	// Blob is the raw body bytes, opaque to the core.
	Blob []byte `json:"blob"`

	// Meta is recorded transport metadata (capped, allowlisted).
	Meta map[string]string `json:"meta,omitempty"`
}
