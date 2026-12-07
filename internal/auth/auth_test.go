package auth

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/typograph/notimux/internal/core"
)

func TestMintToken(t *testing.T) {
	a, hashA, prefixA, err := MintToken()
	if err != nil {
		t.Fatalf("mint: %v", err)
	}
	b, hashB, _, _ := MintToken()

	for _, tok := range []string{a, b} {
		if len(tok) != len(TokenPrefix)+43 {
			t.Fatalf("token %q: want %d chars, got %d", tok, len(TokenPrefix)+43, len(tok))
		}
		if tok[:len(TokenPrefix)] != TokenPrefix {
			t.Fatalf("token %q: missing %q prefix", tok, TokenPrefix)
		}
	}
	if a == b {
		t.Fatal("two mints produced the same token")
	}
	if hashA == hashB {
		t.Fatal("two mints produced the same hash")
	}
	if hashA != HashToken(a) {
		t.Fatal("hash is not deterministic")
	}
	if prefixA != a[:12] {
		t.Fatalf("prefix %q is not the token's first 12 chars", prefixA)
	}
}

func TestCheckInvite(t *testing.T) {
	if !CheckInvite("", "") {
		t.Fatal("open registration must accept anything")
	}
	if !CheckInvite("whatever", "") {
		t.Fatal("open registration must accept anything")
	}
	if !CheckInvite("sesame", "sesame") {
		t.Fatal("matching invite must pass")
	}
	if CheckInvite("sesam", "sesame") {
		t.Fatal("wrong invite must fail")
	}
	if CheckInvite("", "sesame") {
		t.Fatal("missing invite must fail when one is configured")
	}
}

func TestBearerToken(t *testing.T) {
	r := httptest.NewRequest(http.MethodGet, "/", nil)
	if _, ok := BearerToken(r); ok {
		t.Fatal("no header must not parse")
	}
	r.Header.Set("Authorization", "ntmx_wrong")
	if _, ok := BearerToken(r); ok {
		t.Fatal("non-Bearer scheme must not parse")
	}
	r.Header.Set("Authorization", "Bearer ntmx_abc")
	tok, ok := BearerToken(r)
	if !ok || tok != "ntmx_abc" {
		t.Fatalf("got %q, %v", tok, ok)
	}
	r.Header.Set("Authorization", "Bearer   ")
	if _, ok := BearerToken(r); ok {
		t.Fatal("empty bearer token must not parse")
	}
}

type fakeResolver struct {
	principal core.Principal
	err       error
}

func (f fakeResolver) AccountByTokenHash(context.Context, string) (core.Principal, error) {
	return f.principal, f.err
}

func TestMiddleware(t *testing.T) {
	good := fakeResolver{principal: core.Principal{Account: core.Account{ID: "acct_x"}, TokenID: "tok_x"}}
	bad := fakeResolver{err: ErrUnauthorized}

	handler := func(w http.ResponseWriter, r *http.Request) {
		p, ok := PrincipalFrom(r.Context())
		if !ok {
			t.Error("handler: principal missing from context")
		}
		if p.Account.ID != "acct_x" {
			t.Errorf("handler: got principal %q", p.Account.ID)
		}
		w.WriteHeader(http.StatusOK)
	}

	for _, tc := range []struct {
		name   string
		res    Resolver
		header string
		want   int
	}{
		{"no header", good, "", http.StatusUnauthorized},
		{"unknown token", bad, "Bearer ntmx_unknown", http.StatusUnauthorized},
		{"valid token", good, "Bearer ntmx_good", http.StatusOK},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var wrapped http.Handler = http.HandlerFunc(handler)
			wrapped = Middleware(tc.res, nil)(wrapped)
			r := httptest.NewRequest(http.MethodGet, "/", nil)
			if tc.header != "" {
				r.Header.Set("Authorization", tc.header)
			}
			w := httptest.NewRecorder()
			wrapped.ServeHTTP(w, r)
			if w.Code != tc.want {
				t.Fatalf("status = %d, want %d", w.Code, tc.want)
			}
		})
	}
}

func TestErrors(t *testing.T) {
	if !errors.Is(ErrUnauthorized, ErrUnauthorized) {
		t.Fatal("ErrUnauthorized should match itself")
	}
}
