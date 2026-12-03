// Package auth implements account identity: bearer-token minting and
// verification, the registration invite gate, and the middleware that
// places the authenticated principal into request contexts (ROADMAP.md §7).
//
// This is the core's only credential concern. Ingest adapters own
// sender-authentication (their per-stream configuration); consumers own
// delivery credentials. Nothing in this package reads either.
package auth

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"net/http"
	"strings"

	"github.com/typograph/notimux/internal/core"
)

// ErrUnauthorized is returned when a token is missing, unknown, or
// revoked.
var ErrUnauthorized = errors.New("auth: invalid or revoked token")

// TokenPrefix is the prefix of every notimux bearer token.
const TokenPrefix = "ntmx_"

// MintToken generates a fresh bearer token along with its storage hash
// (hex-encoded SHA-256) and a display prefix. The token value is shown to
// its caller exactly once; only the hash is ever stored.
func MintToken() (token, hash, prefix string, err error) {
	buf := make([]byte, 32)
	if _, err := rand.Read(buf); err != nil {
		return "", "", "", err
	}
	token = TokenPrefix + base64.RawURLEncoding.EncodeToString(buf)
	return token, HashToken(token), token[:12], nil
}

// HashToken returns the hex-encoded SHA-256 of a token. Lookup happens by
// this hash, so the stored form never contains the credential itself.
func HashToken(token string) string {
	sum := sha256.Sum256([]byte(token))
	return hex.EncodeToString(sum[:])
}

// NewID mints a random identifier with the given prefix — accounts,
// tokens, and (from M2) streams.
func NewID(prefix string) (string, error) {
	buf := make([]byte, 16)
	if _, err := rand.Read(buf); err != nil {
		return "", err
	}
	return prefix + "_" + base64.RawURLEncoding.EncodeToString(buf), nil
}

// CheckInvite reports whether provided satisfies the configured invite
// code. An empty want means registration is open.
func CheckInvite(provided, want string) bool {
	if want == "" {
		return true
	}
	return subtle.ConstantTimeCompare([]byte(provided), []byte(want)) == 1
}

// BearerFromHeader extracts a bearer token from an Authorization header
// value.
func BearerFromHeader(header string) (string, bool) {
	rest, ok := strings.CutPrefix(header, "Bearer ")
	if !ok {
		return "", false
	}
	rest = strings.TrimSpace(rest)
	return rest, rest != ""
}

// BearerToken extracts a bearer token from a request.
func BearerToken(r *http.Request) (string, bool) {
	return BearerFromHeader(r.Header.Get("Authorization"))
}

// Resolver resolves a token hash to its account. It is implemented by the
// store; resolving also records token usage.
type Resolver interface {
	AccountByTokenHash(ctx context.Context, tokenHash string) (core.Principal, error)
}

type ctxKey struct{}

// WithPrincipal returns a context carrying p.
func WithPrincipal(ctx context.Context, p core.Principal) context.Context {
	return context.WithValue(ctx, ctxKey{}, p)
}

// PrincipalFrom returns the principal in ctx, if authenticated.
func PrincipalFrom(ctx context.Context) (core.Principal, bool) {
	p, ok := ctx.Value(ctxKey{}).(core.Principal)
	return p, ok
}

// Middleware authenticates Bearer tokens and places the principal in the
// request context. Unauthenticated requests get a 401.
func Middleware(resolve Resolver) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			token, ok := BearerToken(r)
			if !ok {
				unauthorized(w)
				return
			}
			p, err := resolve.AccountByTokenHash(r.Context(), HashToken(token))
			if err != nil {
				unauthorized(w)
				return
			}
			next.ServeHTTP(w, r.WithContext(WithPrincipal(r.Context(), p)))
		})
	}
}

func unauthorized(w http.ResponseWriter) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusUnauthorized)
	_, _ = w.Write([]byte(`{"error":"invalid or missing bearer token"}` + "\n"))
}
