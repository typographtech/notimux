package api

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"

	"github.com/typograph/notimux/internal/config"
	"github.com/typograph/notimux/internal/store"
)

func newTestServer(t *testing.T, invite string) http.Handler {
	t.Helper()
	ctx := context.Background()
	st, err := store.OpenSQLite(ctx, filepath.Join(t.TempDir(), "test.db"))
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })
	if err := st.Migrate(ctx); err != nil {
		t.Fatalf("migrate: %v", err)
	}
	srv := New(config.Config{InviteCode: invite}, st, slog.New(slog.DiscardHandler))
	return srv.Handler()
}

// register creates an account and returns its status, decoded body, and
// minted token (when present).
func register(t *testing.T, h http.Handler, name, invite string) (int, map[string]any, string) {
	t.Helper()
	body, _ := json.Marshal(map[string]string{"name": name, "invite_code": invite})
	r := httptest.NewRequest(http.MethodPost, "/v1/agents", bytes.NewReader(body))
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)

	var decoded map[string]any
	_ = json.Unmarshal(w.Body.Bytes(), &decoded)
	token, _ := decoded["token"].(string)
	return w.Code, decoded, token
}

// authed performs a request with an optional bearer token and optional
// JSON body.
func authed(t *testing.T, h http.Handler, method, path, token, body string) *httptest.ResponseRecorder {
	t.Helper()
	var r *http.Request
	if body == "" {
		r = httptest.NewRequest(method, path, nil)
	} else {
		r = httptest.NewRequest(method, path, strings.NewReader(body))
	}
	if token != "" {
		r.Header.Set("Authorization", "Bearer "+token)
	}
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	return w
}

func TestRegisterOpenFlow(t *testing.T) {
	h := newTestServer(t, "")

	code, body, token := register(t, h, "ci-bot", "")
	if code != http.StatusCreated {
		t.Fatalf("register status = %d", code)
	}
	if !strings.HasPrefix(token, "ntmx_") {
		t.Fatalf("register returned no token: %v", body)
	}
	if body["agent_id"] == "" || body["name"] != "ci-bot" {
		t.Fatalf("register body: %v", body)
	}

	// The token authenticates.
	w := authed(t, h, http.MethodGet, "/v1/me", token, "")
	if w.Code != http.StatusOK {
		t.Fatalf("/v1/me status = %d", w.Code)
	}
	var me map[string]any
	_ = json.Unmarshal(w.Body.Bytes(), &me)
	if me["name"] != "ci-bot" {
		t.Fatalf("/v1/me body: %v", me)
	}
}

func TestRegisterInviteGated(t *testing.T) {
	h := newTestServer(t, "sesame")

	if code, _, _ := register(t, h, "a", ""); code != http.StatusForbidden {
		t.Fatalf("missing invite: status = %d", code)
	}
	if code, _, _ := register(t, h, "b", "wrong"); code != http.StatusForbidden {
		t.Fatalf("wrong invite: status = %d", code)
	}
	if code, _, token := register(t, h, "c", "sesame"); code != http.StatusCreated || token == "" {
		t.Fatalf("right invite: status = %d", code)
	}
}

func TestRegisterValidation(t *testing.T) {
	h := newTestServer(t, "")

	if code, _, _ := register(t, h, "", ""); code != http.StatusBadRequest {
		t.Fatalf("empty name: status = %d", code)
	}
	if code, _, _ := register(t, h, strings.Repeat("x", 65), ""); code != http.StatusBadRequest {
		t.Fatalf("long name: status = %d", code)
	}

	r := httptest.NewRequest(http.MethodPost, "/v1/agents", strings.NewReader("{not json"))
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	if w.Code != http.StatusBadRequest {
		t.Fatalf("bad JSON: status = %d", w.Code)
	}
}

func TestRegisterRateLimit(t *testing.T) {
	h := newTestServer(t, "")
	for i := 0; i < 3; i++ {
		if code, _, _ := register(t, h, "bot", ""); code != http.StatusCreated {
			t.Fatalf("register %d: unexpected status %d", i, code)
		}
	}
	if code, _, _ := register(t, h, "bot", ""); code != http.StatusTooManyRequests {
		t.Fatalf("4th register: status = %d, want 429", code)
	}
}

func TestAuthRequired(t *testing.T) {
	h := newTestServer(t, "")

	for _, tc := range []struct {
		name, header string
	}{
		{"no header", ""},
		{"wrong scheme", "ntmx_bad"},
		{"garbage token", "ntmx_garbage"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := httptest.NewRequest(http.MethodGet, "/v1/me", nil)
			if tc.header != "" {
				r.Header.Set("Authorization", tc.header)
			}
			w := httptest.NewRecorder()
			h.ServeHTTP(w, r)
			if w.Code != http.StatusUnauthorized {
				t.Fatalf("status = %d, want 401", w.Code)
			}
		})
	}
}

func TestTokenLifecycle(t *testing.T) {
	h := newTestServer(t, "")
	_, _, token := register(t, h, "ci-bot", "")

	// Mint a second token.
	w := authed(t, h, http.MethodPost, "/v1/tokens", token, `{"name":"ci"}`)
	if w.Code != http.StatusCreated {
		t.Fatalf("create token: status = %d", w.Code)
	}
	var created map[string]any
	_ = json.Unmarshal(w.Body.Bytes(), &created)
	second, _ := created["token"].(string)
	tokenID, _ := created["token_id"].(string)
	if second == "" || tokenID == "" {
		t.Fatalf("create token body: %v", created)
	}

	// Both tokens appear in the list, without token material.
	w = authed(t, h, http.MethodGet, "/v1/tokens", token, "")
	if w.Code != http.StatusOK {
		t.Fatalf("list tokens: status = %d", w.Code)
	}
	var listed struct {
		Tokens []map[string]any `json:"tokens"`
	}
	_ = json.Unmarshal(w.Body.Bytes(), &listed)
	if len(listed.Tokens) != 2 {
		t.Fatalf("listed %d tokens, want 2", len(listed.Tokens))
	}
	for _, tok := range listed.Tokens {
		if _, has := tok["token"]; has {
			t.Fatal("token list must not contain token material")
		}
	}

	// The second token authenticates; then revoke it.
	if w := authed(t, h, http.MethodGet, "/v1/me", second, ""); w.Code != http.StatusOK {
		t.Fatalf("second token should authenticate: %d", w.Code)
	}
	if w := authed(t, h, http.MethodDelete, "/v1/tokens/"+tokenID, token, ""); w.Code != http.StatusNoContent {
		t.Fatalf("revoke: status = %d", w.Code)
	}
	if w := authed(t, h, http.MethodGet, "/v1/me", second, ""); w.Code != http.StatusUnauthorized {
		t.Fatalf("revoked token should not authenticate: %d", w.Code)
	}
	// The original token still works.
	if w := authed(t, h, http.MethodGet, "/v1/me", token, ""); w.Code != http.StatusOK {
		t.Fatalf("original token should still work: %d", w.Code)
	}

	// Revoking an unknown token is 404.
	if w := authed(t, h, http.MethodDelete, "/v1/tokens/tok_doesnotexist", token, ""); w.Code != http.StatusNotFound {
		t.Fatalf("unknown revoke: status = %d", w.Code)
	}
}

func TestHealth(t *testing.T) {
	h := newTestServer(t, "")
	if w := authed(t, h, http.MethodGet, "/healthz", "", ""); w.Code != http.StatusOK {
		t.Fatalf("healthz: status = %d", w.Code)
	}
}
