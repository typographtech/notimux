package store

import (
	"context"
	"fmt"
	"time"

	"github.com/typograph/notimux/internal/auth"
)

// Token is a stored bearer-token record. The token value itself never
// appears here: only its hash (which never leaves SQL) and display prefix.
type Token struct {
	ID         string     `json:"token_id"`
	Name       string     `json:"name"`
	Prefix     string     `json:"prefix"`
	CreatedAt  time.Time  `json:"created_at"`
	LastUsedAt *time.Time `json:"last_used_at,omitempty"`
	RevokedAt  *time.Time `json:"revoked_at,omitempty"`
}

// CreateToken mints and stores a new token for an account. The returned
// Token record is safe to display; the second return value is the plaintext
// token, shown once.
func (s *Store) CreateToken(ctx context.Context, accountID, name string) (Token, string, error) {
	token, hash, prefix, err := auth.MintToken()
	if err != nil {
		return Token{}, "", err
	}
	id, err := auth.NewID("tok")
	if err != nil {
		return Token{}, "", err
	}
	now := time.Now().UTC()
	if _, err := s.db.ExecContext(ctx, `
		INSERT INTO tokens (id, account_id, name, prefix, token_hash, created_at)
		VALUES (?, ?, ?, ?, ?, ?)`,
		id, accountID, name, prefix, hash, formatTime(now),
	); err != nil {
		return Token{}, "", fmt.Errorf("store: create token: %w", err)
	}
	return Token{ID: id, Name: name, Prefix: prefix, CreatedAt: now}, token, nil
}

// ListTokens returns all of an account's tokens, newest first.
func (s *Store) ListTokens(ctx context.Context, accountID string) ([]Token, error) {
	rows, err := s.db.QueryContext(ctx, `
		SELECT id, name, prefix, created_at, last_used_at, revoked_at
		FROM tokens
		WHERE account_id = ?
		ORDER BY created_at DESC, id DESC`,
		accountID,
	)
	if err != nil {
		return nil, fmt.Errorf("store: list tokens: %w", err)
	}
	defer rows.Close()

	var tokens []Token
	for rows.Next() {
		var tok Token
		var created, lastUsed, revoked *string
		if err := rows.Scan(&tok.ID, &tok.Name, &tok.Prefix, &created, &lastUsed, &revoked); err != nil {
			return nil, fmt.Errorf("store: list tokens: %w", err)
		}
		if tok.CreatedAt, err = parseTime(*created); err != nil {
			return nil, fmt.Errorf("store: list tokens: %w", err)
		}
		tok.LastUsedAt = parseTimePtr(lastUsed)
		tok.RevokedAt = parseTimePtr(revoked)
		tokens = append(tokens, tok)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("store: list tokens: %w", err)
	}
	return tokens, nil
}

// RevokeToken revokes one of an account's tokens. A token that does not
// exist, is already revoked, or belongs to a different account reports
// ErrNotFound — callers cannot distinguish foreign tokens from missing
// ones.
func (s *Store) RevokeToken(ctx context.Context, accountID, tokenID string) error {
	res, err := s.db.ExecContext(ctx, `
		UPDATE tokens SET revoked_at = ?
		WHERE id = ? AND account_id = ? AND revoked_at IS NULL`,
		formatTime(time.Now()), tokenID, accountID,
	)
	if err != nil {
		return fmt.Errorf("store: revoke token: %w", err)
	}
	if n, err := res.RowsAffected(); err != nil {
		return fmt.Errorf("store: revoke token: %w", err)
	} else if n == 0 {
		return ErrNotFound
	}
	return nil
}

func parseTimePtr(s *string) *time.Time {
	if s == nil || *s == "" {
		return nil
	}
	t, err := parseTime(*s)
	if err != nil {
		return nil
	}
	return &t
}
