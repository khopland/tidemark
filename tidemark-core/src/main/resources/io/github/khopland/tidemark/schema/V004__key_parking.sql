-- Per-key parking queue for KeyErrorPolicy.PARK_KEY (zero head-of-line blocking on keyed feeds).
-- Idempotent and safe to run twice.

CREATE TABLE IF NOT EXISTS tidemark.feed_parked_key (
    id              bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    feed_name       text NOT NULL,
    partition_name  text NOT NULL,
    shard_key       text NOT NULL,
    before_cursor   text,
    cursor_value    text,
    error           text NOT NULL,
    attempts        integer NOT NULL DEFAULT 1,
    parked_at       timestamptz NOT NULL DEFAULT now(),
    next_retry_at   timestamptz NOT NULL
);

CREATE INDEX IF NOT EXISTS feed_parked_key_lookup
    ON tidemark.feed_parked_key (feed_name, partition_name, shard_key, id);

CREATE INDEX IF NOT EXISTS feed_parked_key_due
    ON tidemark.feed_parked_key (feed_name, partition_name, next_retry_at, id);

INSERT INTO tidemark.feed_schema_version (version) VALUES (4) ON CONFLICT DO NOTHING;
