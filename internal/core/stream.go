package core

import "time"

// Stream is a named, owned ingestion point. Core fields only — the
// adapter-owned credential configuration lives in a separate opaque store
// the core never interprets (ROADMAP.md §8). A stream is owned by exactly
// one account, and every token of that account has full access
// (ROADMAP.md §7).
type Stream struct {
	ID           string    `json:"stream_id"`
	OwnerAccount string    `json:"owner_account"`
	Name         string    `json:"name"`
	Source       string    `json:"source"`
	MetaPolicy   string    `json:"meta_policy"`
	CreatedAt    time.Time `json:"created_at"`
}
