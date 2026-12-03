package store

import (
	"context"
	"database/sql"
	"errors"
	"path/filepath"
	"testing"
	"time"

	"github.com/typograph/notimux/internal/auth"
)

func testStore(t *testing.T) *Store {
	t.Helper()
	ctx := context.Background()
	st, err := OpenSQLite(ctx, filepath.Join(t.TempDir(), "test.db"))
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })
	if err := st.Migrate(ctx); err != nil {
		t.Fatalf("migrate: %v", err)
	}
	return st
}

func TestMigrateIdempotent(t *testing.T) {
	st := testStore(t) // migrates once on setup
	if err := st.Migrate(context.Background()); err != nil {
		t.Fatalf("second migrate: %v", err)
	}
	var count int
	if err := st.db.QueryRow(`SELECT COUNT(*) FROM schema_migrations`).Scan(&count); err != nil {
		t.Fatalf("count: %v", err)
	}
	if count != 2 {
		t.Fatalf("expected 2 applied migrations, got %d", count)
	}
}

func TestAccountTokenLifecycle(t *testing.T) {
	ctx := context.Background()
	st := testStore(t)

	acct, err := st.CreateAccount(ctx, "ci-bot")
	if err != nil {
		t.Fatalf("create account: %v", err)
	}
	if acct.ID == "" || acct.Name != "ci-bot" {
		t.Fatalf("bad account: %+v", acct)
	}

	tok, plaintext, err := st.CreateToken(ctx, acct.ID, "default")
	if err != nil {
		t.Fatalf("create token: %v", err)
	}
	if plaintext == "" || tok.Prefix != plaintext[:12] {
		t.Fatalf("bad token mint: %+v", tok)
	}

	// The plaintext token resolves to its account and records usage.
	p, err := st.AccountByTokenHash(ctx, auth.HashToken(plaintext))
	if err != nil {
		t.Fatalf("resolve: %v", err)
	}
	if p.Account.ID != acct.ID || p.TokenID != tok.ID {
		t.Fatalf("resolved principal: %+v", p)
	}

	toks, err := st.ListTokens(ctx, acct.ID)
	if err != nil {
		t.Fatalf("list: %v", err)
	}
	if len(toks) != 1 || toks[0].ID != tok.ID {
		t.Fatalf("listed tokens: %+v", toks)
	}
	if toks[0].LastUsedAt == nil {
		t.Fatal("token usage should have been recorded on resolve")
	}

	// A garbage hash does not authenticate.
	if _, err := st.AccountByTokenHash(ctx, auth.HashToken("ntmx_garbage")); !errors.Is(err, auth.ErrUnauthorized) {
		t.Fatalf("garbage hash: want auth.ErrUnauthorized, got %v", err)
	}

	// Revocation stops authentication, and the revocation is visible.
	if err := st.RevokeToken(ctx, acct.ID, tok.ID); err != nil {
		t.Fatalf("revoke: %v", err)
	}
	if _, err := st.AccountByTokenHash(ctx, auth.HashToken(plaintext)); !errors.Is(err, auth.ErrUnauthorized) {
		t.Fatalf("revoked token: want auth.ErrUnauthorized, got %v", err)
	}
	toks, err = st.ListTokens(ctx, acct.ID)
	if err != nil {
		t.Fatalf("list: %v", err)
	}
	if len(toks) != 1 || toks[0].RevokedAt == nil {
		t.Fatalf("revocation not visible: %+v", toks)
	}

	// Revoking again reports not found (already revoked).
	if err := st.RevokeToken(ctx, acct.ID, tok.ID); !errors.Is(err, ErrNotFound) {
		t.Fatalf("double revoke: want ErrNotFound, got %v", err)
	}
}

func TestTokenUsageTouchThrottled(t *testing.T) {
	ctx := context.Background()
	st := testStore(t)

	acct, err := st.CreateAccount(ctx, "hot-token")
	if err != nil {
		t.Fatalf("create account: %v", err)
	}
	_, plaintext, err := st.CreateToken(ctx, acct.ID, "default")
	if err != nil {
		t.Fatalf("create token: %v", err)
	}

	// First resolve records usage.
	if _, err := st.AccountByTokenHash(ctx, auth.HashToken(plaintext)); err != nil {
		t.Fatalf("first resolve: %v", err)
	}
	toks, err := st.ListTokens(ctx, acct.ID)
	if err != nil || len(toks) != 1 {
		t.Fatalf("list: %v, %d", err, len(toks))
	}
	first := toks[0].LastUsedAt
	if first == nil {
		t.Fatal("first resolve should record usage")
	}

	// A second resolve within the touch interval must not rewrite
	// last_used_at: hot tokens are not a write per request.
	if _, err := st.AccountByTokenHash(ctx, auth.HashToken(plaintext)); err != nil {
		t.Fatalf("second resolve: %v", err)
	}
	toks, err = st.ListTokens(ctx, acct.ID)
	if err != nil || len(toks) != 1 {
		t.Fatalf("list: %v, %d", err, len(toks))
	}
	if !toks[0].LastUsedAt.Equal(*first) {
		t.Fatalf("throttled touch rewrote last_used_at: %v != %v", *toks[0].LastUsedAt, *first)
	}
}

func TestTouchNeeded(t *testing.T) {
	fresh := sql.NullString{String: formatTime(time.Now().Add(-10 * time.Second)), Valid: true}
	stale := sql.NullString{String: formatTime(time.Now().Add(-2 * time.Minute)), Valid: true}
	cases := []struct {
		name string
		in   sql.NullString
		want bool
	}{
		{"null", sql.NullString{}, true},
		{"empty", sql.NullString{String: "", Valid: true}, true},
		{"unparseable", sql.NullString{String: "not-a-time", Valid: true}, true},
		{"fresh", fresh, false},
		{"stale", stale, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := touchNeeded(tc.in); got != tc.want {
				t.Fatalf("touchNeeded(%v) = %v, want %v", tc.in, got, tc.want)
			}
		})
	}
}

func TestRevokeForeignToken(t *testing.T) {
	ctx := context.Background()
	st := testStore(t)

	alice, _ := st.CreateAccount(ctx, "alice")
	bob, _ := st.CreateAccount(ctx, "bob")
	_, plaintext, err := st.CreateToken(ctx, alice.ID, "default")
	if err != nil {
		t.Fatalf("create token: %v", err)
	}
	_ = bob

	// Bob cannot revoke Alice's token, and cannot tell it exists.
	if err := st.RevokeToken(ctx, bob.ID, lookupTokenID(t, st, plaintext)); !errors.Is(err, ErrNotFound) {
		t.Fatalf("foreign revoke: want ErrNotFound, got %v", err)
	}
	// Alice still authenticates.
	if _, err := st.AccountByTokenHash(ctx, auth.HashToken(plaintext)); err != nil {
		t.Fatalf("alice's token should still work: %v", err)
	}
}

// lookupTokenID fetches the stored record ID for a plaintext token, for
// test assertions that exercise ownership checks.
func lookupTokenID(t *testing.T, st *Store, plaintext string) string {
	t.Helper()
	var id string
	if err := st.db.QueryRow(
		`SELECT id FROM tokens WHERE token_hash = ?`, auth.HashToken(plaintext),
	).Scan(&id); err != nil {
		t.Fatalf("lookup token: %v", err)
	}
	return id
}
