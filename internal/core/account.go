package core

import "time"

// Account is a notimux identity. The same model serves agents and humans:
// a bearer token authenticates as an account, and every adapter on both
// sides of the spine sees the same principal (ROADMAP.md §7).
type Account struct {
	ID        string    `json:"id"`
	Name      string    `json:"name"`
	CreatedAt time.Time `json:"created_at"`
}

// Principal is the authenticated account for a request, plus the token
// that authenticated it.
type Principal struct {
	Account Account
	TokenID string
}
