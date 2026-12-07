package delivery

import (
	"bytes"
	"context"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"time"
)

// The verification handshake (ROADMAP.md §6): before a subscription
// goes active, notimux POSTs a signed verification body to the
// callback and requires the challenge echoed back, compared in
// constant time. The receiver convention is 2xx with the challenge as
// the exact response body, or as a JSON {"challenge": "…"} field; both
// are accepted. Errors are categorical — never response bytes: the
// receiver is untrusted until the echo proves otherwise, and no
// response oracle rides back to the caller.

// Handshake error categories. These strings surface verbatim in the
// CallbackEndpointError data and deliveryStatus.lastError.
var (
	ErrEndpointUnreachable = errors.New("delivery: callback endpoint unreachable")
	ErrEndpointRejected    = errors.New("delivery: callback endpoint rejected verification")
	ErrChallengeMismatch   = errors.New("delivery: callback did not echo the challenge")
)

// verificationBody is the handshake request body.
type verificationBody struct {
	Type      string `json:"type"`
	Challenge string `json:"challenge"`
}

// verificationResponse accepts either echo convention.
type verificationResponse struct {
	Challenge *string `json:"challenge"`
}

// verificationBodyLimit bounds the echo read — a verification receiver
// answers with a challenge, not a file.
const verificationBodyLimit = 4 * 1024

// VerifyCallback sends the handshake for subscription subID and checks
// the echo. The POST is itself a signed Standard Webhooks delivery, so
// the receiver validates it with the secret it already knows (the one
// it supplied at subscribe).
func VerifyCallback(ctx context.Context, client *http.Client, url, subID string, secret []byte) error {
	challenge, err := MintID("vrf_", 32)
	if err != nil {
		return err
	}
	body, merr := json.Marshal(verificationBody{Type: "verification", Challenge: challenge})
	if merr != nil {
		return merr
	}
	id, err := MintID("ver_", 16)
	if err != nil {
		return err
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(body))
	if err != nil {
		return ErrEndpointUnreachable
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-MCP-Subscription-Id", subID)
	for k, v := range SignHeaders([][]byte{secret}, id, time.Now(), body) {
		req.Header.Set(k, v)
	}

	resp, err := client.Do(req)
	if err != nil {
		// Category order matters: guard verdicts are not network
		// failures — "address blocked" and "unresolvable" must survive
		// the transport's error wrapping.
		if errors.Is(err, ErrBlockedIP) {
			return ErrBlockedIP
		}
		if errors.Is(err, ErrUnresolvable) {
			return ErrUnresolvable
		}
		if errors.Is(err, ErrRedirect) {
			return ErrEndpointRejected
		}
		return ErrEndpointUnreachable
	}
	defer resp.Body.Close()

	if resp.StatusCode/100 != 2 {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, verificationBodyLimit))
		return ErrEndpointRejected
	}
	echoRaw, _ := io.ReadAll(io.LimitReader(resp.Body, verificationBodyLimit))

	echo := ""
	var parsed verificationResponse
	if json.Unmarshal(echoRaw, &parsed) == nil && parsed.Challenge != nil {
		echo = *parsed.Challenge
	} else {
		echo = string(bytes.TrimSpace(echoRaw))
	}
	// Constant-time: length is public (it is the challenge's own), the
	// bytes are not.
	if subtle.ConstantTimeCompare([]byte(echo), []byte(challenge)) != 1 {
		return ErrChallengeMismatch
	}
	return nil
}
