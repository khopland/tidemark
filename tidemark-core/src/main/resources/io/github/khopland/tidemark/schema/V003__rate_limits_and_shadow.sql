-- Cluster-wide token-bucket rate limits, shadow/canary feed divergence records, and upstream DAG lineage.
-- Idempotent and safe to run twice.

CREATE TABLE IF NOT EXISTS tidemark.feed_rate_limit (
    feed_name   text PRIMARY KEY,
    tokens      double precision NOT NULL,
    updated_at  timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS tidemark.feed_shadow_diff (
    id              bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    shadow_feed     text NOT NULL,
    baseline_feed   text NOT NULL,
    partition_name  text NOT NULL,
    cursor_value    text,
    baseline_hash   text NOT NULL,
    shadow_hash     text NOT NULL,
    detail          text,
    detected_at     timestamptz NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS feed_shadow_diff_recent
    ON tidemark.feed_shadow_diff (shadow_feed, id DESC);

ALTER TABLE tidemark.feed
    ADD COLUMN IF NOT EXISTS upstream_feeds text[];

INSERT INTO tidemark.feed_schema_version (version) VALUES (3) ON CONFLICT DO NOTHING;
