package delivery

import (
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"errors"
	"strconv"
	"strings"
	"time"
)

// Standard Webhooks v1 signing for outbound deliveries — the same
// scheme the swh ingest adapter verifies inbound (internal/ingest/
// swh.go). sign_test cross-checks the two implementations against each
// other: the outbound signer must always satisfy the inbound verifier.

// Client-supplied secret bounds: a whsec_ value, base64 of 24–64 bytes.
// The spec's floor keeps brute force off the HMAC; the ceiling keeps
// storage and header computation bounded.
const (
	secretPrefix   = "whsec_"
	minSecretBytes = 24
	maxSecretBytes = 64
)

// ErrBadSecret reports a secret outside the bounds.
var ErrBadSecret = errors.New("delivery: secret must be whsec_ followed by base64 of 24-64 bytes")

// DecodeSecret validates and decodes a client-supplied whsec_ secret.
func DecodeSecret(secret string) ([]byte, error) {
	rest, ok := strings.CutPrefix(secret, secretPrefix)
	if !ok {
		return nil, ErrBadSecret
	}
	raw, err := base64.StdEncoding.DecodeString(rest)
	if err != nil {
		return nil, ErrBadSecret
	}
	if len(raw) < minSecretBytes || len(raw) > maxSecretBytes {
		return nil, ErrBadSecret
	}
	return raw, nil
}

// SignHeaders returns the Standard Webhooks delivery headers signing
// id at when over body: webhook-id, webhook-timestamp, and
// webhook-signature — one "v1,<base64>" field per secret over
// "id.timestamp.body", space-separated in the Standard Webhooks
// multi-signature form (a rotation grace signs with both the old and
// the new secret; the inbound swh adapter accepts multiple v1 fields).
//
// The webhook-id is the transport message identity, and MUST NOT be
// derived from eventId (SEP-3415, confirmed against the conformance
// suites 2026-12-07): eventId is upstream-controlled — a GitHub
// delivery GUID or a sender's body-borne ID — so it can never become
// notimux's message identity. The engine mints a fresh webhook-id per
// delivered message and reuses it across that message's retries;
// redelivery dedup is receiver-side, by the eventId every event body
// carries. Each retry regenerates the timestamp and signature, so
// retries survive the receiver's freshness window. Non-event envelopes
// (verification, gap, terminated) sign with minted ids too — this
// package never derives.
func SignHeaders(secrets [][]byte, id string, at time.Time, body []byte) map[string]string {
	ts := strconv.FormatInt(at.Unix(), 10)
	signed := id + "." + ts + "."
	fields := make([]string, 0, len(secrets))
	for _, secret := range secrets {
		mac := hmac.New(sha256.New, secret)
		mac.Write([]byte(signed))
		mac.Write(body)
		fields = append(fields, "v1,"+base64.StdEncoding.EncodeToString(mac.Sum(nil)))
	}
	return map[string]string{
		"webhook-id":        id,
		"webhook-timestamp": ts,
		"webhook-signature": strings.Join(fields, " "),
	}
}

// MintID mints a random identifier with the given prefix — CSPRNG,
// asserting no identity. Used for verification challenges and the ids
// of non-event envelopes.
func MintID(prefix string, n int) (string, error) {
	buf := make([]byte, n)
	if _, err := rand.Read(buf); err != nil {
		return "", err
	}
	return prefix + base64.RawURLEncoding.EncodeToString(buf), nil
}
