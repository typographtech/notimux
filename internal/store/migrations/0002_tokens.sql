-- Bearer tokens. Only the hex-encoded SHA-256 hash is stored; the token
-- value is shown to its owner exactly once at mint time. (ROADMAP.md §7)
CREATE TABLE tokens (
    id           TEXT PRIMARY KEY,
    account_id   TEXT NOT NULL REFERENCES accounts(id) ON DELETE CASCADE,
    name         TEXT NOT NULL DEFAULT '',
    prefix       TEXT NOT NULL,
    token_hash   TEXT NOT NULL UNIQUE,
    created_at   TEXT NOT NULL,
    last_used_at TEXT,
    revoked_at   TEXT
);
CREATE INDEX idx_tokens_account ON tokens(account_id);
