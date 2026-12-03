package ingest

import (
	"context"
	"encoding/json"
	"fmt"
	"time"
)

// GenericAdapter accepts any sender, verified by an optional shared
// token supplied as `Authorization: Bearer <token>` or `?token=` — no
// signature scheme is attempted (ROADMAP.md §8). notimux generates the
// token at Configure; set_stream_secret replaces it, and an empty secret
// clears it to accept unauthenticated deliveries.
type GenericAdapter struct{}

var _ Adapter = GenericAdapter{}

type genericConfig struct {
	Token       string    `json:"token,omitempty"`
	PrevToken   string    `json:"prev_token,omitempty"`
	PrevExpires time.Time `json:"prev_token_expires,omitempty"`
}

func (GenericAdapter) Source() string      { return "generic" }
func (GenericAdapter) Description() string { return "Any sender, verified by an optional shared token" }

func (a GenericAdapter) Configure(_ context.Context, req ConfigureRequest) (ConfigureResult, error) {
	token, err := mintBase64("", 32)
	if err != nil {
		return ConfigureResult{}, err
	}
	cfg, err := json.Marshal(genericConfig{Token: token})
	if err != nil {
		return ConfigureResult{}, err
	}
	return ConfigureResult{
		IngestConfig: cfg,
		WebhookURL:   webhookURL(req.BaseURL, req.StreamID),
		Secret:       token,
		Instructions: "Send POST deliveries to webhook_url with header 'Authorization: Bearer <secret>' (or '?token=<secret>'). Call set_stream_secret with an empty string to accept unauthenticated deliveries.",
	}, nil
}

func (a GenericAdapter) Rotate(_ context.Context, raw json.RawMessage, _ ConfigureRequest) (RotateResult, error) {
	cfg, err := decodeConfig[genericConfig](raw)
	if err != nil {
		return RotateResult{}, fmt.Errorf("ingest: generic rotate: %w", err)
	}
	token, err := mintBase64("", 32)
	if err != nil {
		return RotateResult{}, err
	}
	cfg.PrevToken = cfg.Token
	cfg.PrevExpires = time.Now().Add(RotationGrace)
	cfg.Token = token
	out, err := json.Marshal(cfg)
	if err != nil {
		return RotateResult{}, err
	}
	return RotateResult{IngestConfig: out, Secret: token}, nil
}

func (a GenericAdapter) SetSecret(_ context.Context, _ json.RawMessage, secret string) (json.RawMessage, error) {
	return json.Marshal(genericConfig{Token: secret})
}

func (a GenericAdapter) Status(raw json.RawMessage) (map[string]any, error) {
	cfg, err := decodeConfig[genericConfig](raw)
	if err != nil {
		return nil, err
	}
	return map[string]any{"token_required": cfg.Token != ""}, nil
}
