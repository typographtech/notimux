// Package api serves the /v1 REST surface: account registration and token
// management (ROADMAP.md §7, §10). Stream management (/v1/streams) and the
// MCP endpoint (/mcp) land in M2 alongside this file; inbound webhook
// ingestion (/hooks) in M3.
package api

import (
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"strings"
	"sync"
	"time"

	"golang.org/x/time/rate"

	"github.com/typograph/notimux/internal/auth"
	"github.com/typograph/notimux/internal/config"
	"github.com/typograph/notimux/internal/store"
)

// maxBody limits JSON request bodies on this surface.
const maxBody = 4 << 10 // 4 KiB

// Server builds the /v1 handlers.
type Server struct {
	cfg   config.Config
	store *store.Store
	log   *slog.Logger
	ips   *ipLimiters
}

// New creates a Server.
func New(cfg config.Config, st *store.Store, log *slog.Logger) *Server {
	return &Server{cfg: cfg, store: st, log: log, ips: newIPLimiters()}
}

// Handler builds the route table.
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", s.handleHealth)
	mux.HandleFunc("POST /v1/agents", s.handleRegister)
	mux.HandleFunc("GET /v1/me", s.auth(s.handleMe))
	mux.HandleFunc("POST /v1/tokens", s.auth(s.handleCreateToken))
	mux.HandleFunc("GET /v1/tokens", s.auth(s.handleListTokens))
	mux.HandleFunc("DELETE /v1/tokens/{id}", s.auth(s.handleRevokeToken))
	return mux
}

// auth wraps a handler with the bearer-token middleware.
func (s *Server) auth(next http.HandlerFunc) http.HandlerFunc {
	return auth.Middleware(s.store)(next).ServeHTTP
}

type registerRequest struct {
	Name       string `json:"name"`
	InviteCode string `json:"invite_code"`
}

// handleRegister creates an account and mints its first token (shown once,
// never stored). Registration is open unless an invite code is configured.
func (s *Server) handleRegister(w http.ResponseWriter, r *http.Request) {
	if !s.ips.Allow(clientIP(r)) {
		writeError(w, http.StatusTooManyRequests, "registration rate limit exceeded; slow down")
		return
	}

	var req registerRequest
	if err := decodeBody(w, r, &req); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	req.Name = strings.TrimSpace(req.Name)
	if req.Name == "" || len(req.Name) > 64 {
		writeError(w, http.StatusBadRequest, "name must be 1-64 characters")
		return
	}
	if !auth.CheckInvite(req.InviteCode, s.cfg.InviteCode) {
		writeError(w, http.StatusForbidden, "registration requires a valid invite code")
		return
	}

	acct, err := s.store.CreateAccount(r.Context(), req.Name)
	if err != nil {
		s.serverError(w, r, err)
		return
	}
	tok, plaintext, err := s.store.CreateToken(r.Context(), acct.ID, "default")
	if err != nil {
		s.serverError(w, r, err)
		return
	}

	s.log.Info("account registered", "account_id", acct.ID, "token_id", tok.ID)
	writeJSON(w, http.StatusCreated, map[string]any{
		"agent_id": acct.ID,
		"name":     acct.Name,
		"token":    plaintext,
	})
}

// handleMe reports the authenticated account.
func (s *Server) handleMe(w http.ResponseWriter, r *http.Request) {
	p, ok := auth.PrincipalFrom(r.Context())
	if !ok {
		writeError(w, http.StatusUnauthorized, "invalid or missing bearer token")
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"agent_id":   p.Account.ID,
		"name":       p.Account.Name,
		"created_at": p.Account.CreatedAt,
	})
}

type tokenRequest struct {
	Name string `json:"name"`
}

// handleCreateToken mints an additional token for the authenticated
// account.
func (s *Server) handleCreateToken(w http.ResponseWriter, r *http.Request) {
	p, ok := auth.PrincipalFrom(r.Context())
	if !ok {
		writeError(w, http.StatusUnauthorized, "invalid or missing bearer token")
		return
	}
	var req tokenRequest
	if err := decodeBody(w, r, &req); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	req.Name = strings.TrimSpace(req.Name)
	if len(req.Name) > 64 {
		writeError(w, http.StatusBadRequest, "name must be at most 64 characters")
		return
	}

	tok, plaintext, err := s.store.CreateToken(r.Context(), p.Account.ID, req.Name)
	if err != nil {
		s.serverError(w, r, err)
		return
	}
	s.log.Info("token minted", "account_id", p.Account.ID, "token_id", tok.ID)
	writeJSON(w, http.StatusCreated, map[string]any{
		"token_id": tok.ID,
		"name":     tok.Name,
		"token":    plaintext,
	})
}

// handleListTokens lists the account's tokens — never any token material.
func (s *Server) handleListTokens(w http.ResponseWriter, r *http.Request) {
	p, ok := auth.PrincipalFrom(r.Context())
	if !ok {
		writeError(w, http.StatusUnauthorized, "invalid or missing bearer token")
		return
	}
	toks, err := s.store.ListTokens(r.Context(), p.Account.ID)
	if err != nil {
		s.serverError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"tokens": toks})
}

// handleRevokeToken revokes one of the account's tokens. A token that does
// not exist or belongs to someone else is reported the same way: 404.
func (s *Server) handleRevokeToken(w http.ResponseWriter, r *http.Request) {
	p, ok := auth.PrincipalFrom(r.Context())
	if !ok {
		writeError(w, http.StatusUnauthorized, "invalid or missing bearer token")
		return
	}
	err := s.store.RevokeToken(r.Context(), p.Account.ID, r.PathValue("id"))
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			writeError(w, http.StatusNotFound, "no such token")
			return
		}
		s.serverError(w, r, err)
		return
	}
	s.log.Info("token revoked", "account_id", p.Account.ID, "token_id", r.PathValue("id"))
	w.WriteHeader(http.StatusNoContent)
}

func (s *Server) handleHealth(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}

// decodeBody parses a small JSON request body.
func decodeBody(w http.ResponseWriter, r *http.Request, v any) error {
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, maxBody)).Decode(v); err != nil {
		return fmt.Errorf("invalid JSON body")
	}
	return nil
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}

func writeError(w http.ResponseWriter, code int, msg string) {
	writeJSON(w, code, map[string]string{"error": msg})
}

func (s *Server) serverError(w http.ResponseWriter, r *http.Request, err error) {
	s.log.Error("internal error", "method", r.Method, "path", r.URL.Path, "err", err)
	writeError(w, http.StatusInternalServerError, "internal error")
}

// clientIP extracts the originating client address. It trusts
// X-Forwarded-For when present — deployments behind a reverse proxy
// should set it; direct clients cannot (they would be the RemoteAddr).
func clientIP(r *http.Request) string {
	if fwd := r.Header.Get("X-Forwarded-For"); fwd != "" {
		first := strings.TrimSpace(strings.SplitN(fwd, ",", 2)[0])
		if first != "" {
			if host, _, err := net.SplitHostPort(first); err == nil {
				return host
			}
			return first
		}
	}
	host, _, err := net.SplitHostPort(r.RemoteAddr)
	if err != nil {
		return r.RemoteAddr
	}
	return host
}

// ipLimiters rate-limits registration per client IP. Registration is a
// rare event; the default is deliberately tight.
//
// Process-local: enforcement is single-node only until a store-backed
// limiter lands before multi-replica SaaS (tracked in the repo's issues;
// see ROADMAP.md §7). Stream-creation caps (ROADMAP.md §7) arrive with
// the stream tools in M2.
type ipLimiters struct {
	mu sync.Mutex
	m  map[string]*ipEntry
}

type ipEntry struct {
	lim  *rate.Limiter
	last time.Time
}

func newIPLimiters() *ipLimiters {
	return &ipLimiters{m: make(map[string]*ipEntry)}
}

// Allow consumes one registration slot for ip.
func (l *ipLimiters) Allow(ip string) bool {
	l.mu.Lock()
	defer l.mu.Unlock()

	e, ok := l.m[ip]
	if !ok {
		e = &ipEntry{lim: rate.NewLimiter(rate.Limit(0.2), 3)} // 3 burst, then 1 per 5s
		l.m[ip] = e
	}
	e.last = time.Now()

	// Opportunistic sweep keeps the map bounded.
	for k, v := range l.m {
		if time.Since(v.last) > time.Hour {
			delete(l.m, k)
		}
	}
	return e.lim.Allow()
}
