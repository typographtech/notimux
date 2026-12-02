-- Accounts: a notimux identity (agent or human). (ROADMAP.md §7)
CREATE TABLE accounts (
    id         TEXT PRIMARY KEY,
    name       TEXT NOT NULL,
    created_at TEXT NOT NULL
);
