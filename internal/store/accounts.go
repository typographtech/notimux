package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	"github.com/typograph/notimux/internal/auth"
	"github.com/typograph/notimux/internal/core"
)

// ErrNotFound reports that a referenced row does not exist (or does not
// belong to the calling account — callers intentionally cannot tell the
// difference).
var ErrNotFound = errors.New("store: not found")

// CreateAccount inserts a new account with the given name and returns it.
func (s *Store) CreateAccount(ctx context.Context, name string) (core.Account, error) {
	id, err := auth.NewID("acct")
	if err != nil {
		return core.Account{}, err
	}
	now := time.Now().UTC()
	if _, err := s.db.ExecContext(ctx,
		`INSERT INTO accounts (id, name, created_at) VALUES (?, ?, ?)`,
		id, name, formatTime(now),
	); err != nil {
		return core.Account{}, fmt.Errorf("store: create account: %w", err)
	}
	return core.Account{ID: id, Name: name, CreatedAt: now}, nil
}

// AccountByTokenHash resolves a non-revoked token to its account and
// records token usage. It implements auth.Resolver; auth failures are
// reported as auth.ErrUnauthorized.
func (s *Store) AccountByTokenHash(ctx context.Context, tokenHash string) (core.Principal, error) {
	row := s.db.QueryRowContext(ctx, `
		SELECT t.id, a.id, a.name, a.created_at
		FROM tokens t
		JOIN accounts a ON a.id = t.account_id
		WHERE t.token_hash = ? AND t.revoked_at IS NULL`,
		tokenHash,
	)
	var tokenID, accountID, accountName, created string
	if err := row.Scan(&tokenID, &accountID, &accountName, &created); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return core.Principal{}, auth.ErrUnauthorized
		}
		return core.Principal{}, fmt.Errorf("store: resolve token: %w", err)
	}
	createdAt, err := parseTime(created)
	if err != nil {
		return core.Principal{}, fmt.Errorf("store: resolve token: %w", err)
	}

	// Record usage; a failed touch does not fail authentication.
	if _, err := s.db.ExecContext(ctx,
		`UPDATE tokens SET last_used_at = ? WHERE id = ?`,
		formatTime(time.Now()), tokenID,
	); err != nil {
		return core.Principal{}, fmt.Errorf("store: touch token: %w", err)
	}

	return core.Principal{
		Account: core.Account{ID: accountID, Name: accountName, CreatedAt: createdAt},
		TokenID: tokenID,
	}, nil
}
