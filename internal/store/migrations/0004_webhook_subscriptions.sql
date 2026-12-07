-- MCP webhook-out subscriptions and the verification cache: consumer-owned
-- state (ROADMAP.md §3 invariant 3, §6). stream_id deliberately has no
-- foreign key — the engine detects revocation through the delivery-time
-- ownership re-check, delivers `terminated`, and cleans up; a cascade would
-- erase the row before the goodbye. Delivery position (the watermark) lives
-- in the broker; it is never duplicated here — one owner per fact.
--
-- secret holds a client-supplied whsec_ value, sealed with the store's AEAD
-- when a key is configured, exactly like ingest_configs (ROADMAP.md §8):
-- signing needs the bytes, so encryption, never hashing.
CREATE TABLE webhook_subscriptions (
    id               TEXT PRIMARY KEY,
    owner_account    TEXT NOT NULL REFERENCES accounts(id) ON DELETE CASCADE,
    stream_id        TEXT NOT NULL,
    url              TEXT NOT NULL,
    event_name       TEXT NOT NULL,
    arguments        TEXT NOT NULL,
    secret           TEXT NOT NULL,
    status           TEXT NOT NULL,
    expires_at       TEXT NOT NULL,
    last_delivery_at TEXT,
    last_error       TEXT,
    last_error_at    TEXT,
    created_at       TEXT NOT NULL,
    updated_at       TEXT NOT NULL,
    UNIQUE (owner_account, url, event_name, arguments)
);
CREATE INDEX idx_webhook_subscriptions_stream ON webhook_subscriptions(stream_id);

-- The verification cache, keyed per (principal, url) per the spec: a
-- callback proven live recently spares re-subscribes the handshake.
CREATE TABLE webhook_verifications (
    owner_account TEXT NOT NULL REFERENCES accounts(id) ON DELETE CASCADE,
    url           TEXT NOT NULL,
    verified_at   TEXT NOT NULL,
    PRIMARY KEY (owner_account, url)
);
