package delivery

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func verifyServer(t *testing.T, status int, echo func(challenge string, w http.ResponseWriter)) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(io.LimitReader(r.Body, verificationBodyLimit))
		var vb verificationBody
		if err := json.Unmarshal(body, &vb); err != nil || vb.Type != "verification" {
			http.Error(w, "not a verification", http.StatusBadRequest)
			return
		}
		w.WriteHeader(status)
		if echo != nil {
			echo(vb.Challenge, w)
		}
	}))
	t.Cleanup(srv.Close)
	return srv
}

func TestVerifyCallbackRawEcho(t *testing.T) {
	srv := verifyServer(t, 200, func(ch string, w http.ResponseWriter) {
		_, _ = w.Write([]byte(ch)) // convention 1: the exact body
	})
	client := GuardConfig{AllowPrivate: true}.Client(2 * time.Second)
	_, secret := testSecret(t)
	if err := VerifyCallback(context.Background(), client, srv.URL, "sub_test", secret); err != nil {
		t.Fatalf("VerifyCallback: %v", err)
	}
}

func TestVerifyCallbackJSONEcho(t *testing.T) {
	srv := verifyServer(t, 200, func(ch string, w http.ResponseWriter) {
		_, _ = w.Write([]byte(`{"challenge":"` + ch + `"}`)) // convention 2: JSON field
	})
	client := GuardConfig{AllowPrivate: true}.Client(2 * time.Second)
	_, secret := testSecret(t)
	if err := VerifyCallback(context.Background(), client, srv.URL, "sub_test", secret); err != nil {
		t.Fatalf("VerifyCallback: %v", err)
	}
}

func TestVerifyCallbackWrongEcho(t *testing.T) {
	srv := verifyServer(t, 200, func(ch string, w http.ResponseWriter) {
		_, _ = w.Write([]byte("definitely-not-" + ch))
	})
	client := GuardConfig{AllowPrivate: true}.Client(2 * time.Second)
	_, secret := testSecret(t)
	err := VerifyCallback(context.Background(), client, srv.URL, "sub_test", secret)
	if !errors.Is(err, ErrChallengeMismatch) {
		t.Fatalf("err = %v, want ErrChallengeMismatch", err)
	}
}

func TestVerifyCallbackRejected(t *testing.T) {
	srv := verifyServer(t, 404, nil)
	client := GuardConfig{AllowPrivate: true}.Client(2 * time.Second)
	_, secret := testSecret(t)
	err := VerifyCallback(context.Background(), client, srv.URL, "sub_test", secret)
	if !errors.Is(err, ErrEndpointRejected) {
		t.Fatalf("err = %v, want ErrEndpointRejected", err)
	}
}

func TestVerifyCallbackUnreachable(t *testing.T) {
	// A closed port on loopback: the relaxed guard dials, the OS
	// refuses.
	client := GuardConfig{AllowPrivate: true}.Client(2 * time.Second)
	_, secret := testSecret(t)
	err := VerifyCallback(context.Background(), client, "http://127.0.0.1:1/x", "sub_test", secret)
	if !errors.Is(err, ErrEndpointUnreachable) {
		t.Fatalf("err = %v, want ErrEndpointUnreachable", err)
	}
}

func TestVerifyCallbackSignsTheHandshake(t *testing.T) {
	// The handshake POST is itself a signed Standard Webhooks delivery
	// — the receiver can authenticate it with the secret it supplied.
	_, secret := testSecret(t)
	var gotID, gotTS, gotSig, gotSubID string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotID = r.Header.Get("webhook-id")
		gotTS = r.Header.Get("webhook-timestamp")
		gotSig = r.Header.Get("webhook-signature")
		gotSubID = r.Header.Get("X-MCP-Subscription-Id")
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(srv.Close)

	client := GuardConfig{AllowPrivate: true}.Client(2 * time.Second)
	err := VerifyCallback(context.Background(), client, srv.URL, "sub_signed", secret)
	// The echo check fails (this receiver returns no challenge) —
	// expected; the assertions are about the headers.
	if !errors.Is(err, ErrChallengeMismatch) {
		t.Fatalf("err = %v, want ErrChallengeMismatch", err)
	}
	if gotID == "" || gotTS == "" || gotSig == "" {
		t.Fatalf("handshake missing SW headers: id=%q ts=%q sig=%q", gotID, gotTS, gotSig)
	}
	if gotSubID != "sub_signed" {
		t.Fatalf("X-MCP-Subscription-Id = %q", gotSubID)
	}
	if len(gotSig) < 4 || gotSig[:3] != "v1," {
		t.Fatalf("signature %q is not a v1 field", gotSig)
	}
}
