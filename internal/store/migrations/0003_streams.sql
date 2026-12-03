-- Streams and adapter-owned ingestion configs (ROADMAP.md §8).
-- ingest_configs.data is opaque to the core: its schema belongs to the
-- ingest adapter for the stream's source.
CREATE TABLE streams (
    id            TEXT PRIMARY KEY,
    owner_account TEXT NOT NULL REFERENCES accounts(id) ON DELETE CASCADE,
    name          TEXT NOT NULL,
    source        TEXT NOT NULL,
    meta_policy   TEXT NOT NULL DEFAULT 'standard',
    created_at    TEXT NOT NULL
);
CREATE INDEX idx_streams_owner ON streams(owner_account);

CREATE TABLE ingest_configs (
    stream_id TEXT PRIMARY KEY REFERENCES streams(id) ON DELETE CASCADE,
    data      TEXT NOT NULL
);
