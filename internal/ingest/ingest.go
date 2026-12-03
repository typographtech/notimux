// Package ingest holds the ingestion adapter framework (ROADMAP.md §8).
// Each adapter owns sender authentication and the credential lifecycle
// for its source; the core stores the adapter's configuration as opaque
// JSON it never interprets. Verify — authenticating inbound deliveries —
// joins the Adapter interface in M3, with the HTTP ingest path.
package ingest

import (
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"
)

// ErrUnsupported is returned by adapters asked for a capability their
// source cannot have — e.g. SetSecret on a source whose credential
// notimux generates.
var ErrUnsupported = errors.New("ingest: unsupported for this source")

// RotationGrace is how long a replaced credential stays valid, so
// deliveries already in flight pass verification (ROADMAP.md §8).
const RotationGrace = 24 * time.Hour

// ConfigureRequest is what an adapter needs to provision a stream.
type ConfigureRequest struct {
	StreamID string
	// BaseURL is notimux's externally reachable base; webhook URLs are
	// built from it.
	BaseURL string
}

// ConfigureResult is what create_stream shows the caller.
type ConfigureResult struct {
	// IngestConfig is the adapter-owned config, stored opaquely by the
	// core (ROADMAP.md §8).
	IngestConfig json.RawMessage
	// WebhookURL is the delivery endpoint for webhook sources.
	WebhookURL string
	// Secret is shown to the caller exactly once; empty when the source
	// has none yet.
	Secret string
	// Instructions tell the caller how to finish setup.
	Instructions string
}

// RotateResult is what rotate_secret shows the caller.
type RotateResult struct {
	IngestConfig json.RawMessage
	Secret       string
}

// Adapter owns sender authentication and the credential lifecycle for a
// source (ROADMAP.md §8). Adapters never parse Blob content; their
// credential schemes operate on transport-level material.
type Adapter interface {
	// Source is the configured source label ("github", "stripe", ...).
	Source() string
	// Description is one line for listings and tool output.
	Description() string
	// Configure provisions a new stream.
	Configure(ctx context.Context, req ConfigureRequest) (ConfigureResult, error)
	// Rotate replaces a credential notimux generates, keeping the
	// previous one valid for RotationGrace.
	Rotate(ctx context.Context, cfg json.RawMessage, req ConfigureRequest) (RotateResult, error)
	// SetSecret stores a credential the provider generates
	// (stripe-style), or any shared token for generic streams.
	// ErrUnsupported for sources that own their credential.
	SetSecret(ctx context.Context, cfg json.RawMessage, secret string) (json.RawMessage, error)
	// Status summarizes the stored config for display. It must never
	// include credential material.
	Status(cfg json.RawMessage) (map[string]any, error)
}

// Registry indexes adapters by source label.
type Registry struct {
	bySource map[string]Adapter
}

// NewRegistry indexes the given adapters by their source labels.
func NewRegistry(adapters ...Adapter) *Registry {
	r := &Registry{bySource: make(map[string]Adapter, len(adapters))}
	for _, a := range adapters {
		r.bySource[a.Source()] = a
	}
	return r
}

// Get returns the adapter for a source label.
func (r *Registry) Get(source string) (Adapter, bool) {
	a, ok := r.bySource[source]
	return a, ok
}

// Sources lists the registered source labels, sorted.
func (r *Registry) Sources() []string {
	srcs := make([]string, 0, len(r.bySource))
	for s := range r.bySource {
		srcs = append(srcs, s)
	}
	sort.Strings(srcs)
	return srcs
}

// webhookURL builds the delivery endpoint handed to providers. The /hooks
// route itself lands with M3 (ROADMAP.md §11).
func webhookURL(base, streamID string) string {
	return strings.TrimRight(base, "/") + "/hooks/" + streamID
}

func mintBytes(n int) ([]byte, error) {
	buf := make([]byte, n)
	if _, err := rand.Read(buf); err != nil {
		return nil, err
	}
	return buf, nil
}

func mintHex(n int) (string, error) {
	buf, err := mintBytes(n)
	if err != nil {
		return "", err
	}
	return hex.EncodeToString(buf), nil
}

func mintBase64(prefix string, n int) (string, error) {
	buf, err := mintBytes(n)
	if err != nil {
		return "", err
	}
	return prefix + base64.RawURLEncoding.EncodeToString(buf), nil
}

// decodeConfig unmarshals an adapter config, tolerating nil (a crash
// between stream creation and config storage leaves none).
func decodeConfig[T any](cfg json.RawMessage) (T, error) {
	var out T
	if len(cfg) == 0 {
		return out, nil
	}
	if err := json.Unmarshal(cfg, &out); err != nil {
		return out, fmt.Errorf("ingest: decode config: %w", err)
	}
	return out, nil
}
