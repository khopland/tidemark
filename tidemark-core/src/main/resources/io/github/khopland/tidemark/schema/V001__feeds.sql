-- The tables of the feeds. Plain tables and one sequence, no functions. Written for the schema "tidemark", which is replaced by
-- the one that is configured.

-- The scripts that have run
CREATE TABLE IF NOT EXISTS tidemark.feed_schema_version (
    version     integer PRIMARY KEY,
    applied_at  timestamptz NOT NULL DEFAULT now()
);

-- One row for each feed (partition_name ''), each of its partitions, and each replay ('~replay/<id>'). A partition is
-- read while neither it nor its feed is paused; pausing the feed leaves the partitions' own rows alone.
CREATE TABLE IF NOT EXISTS tidemark.feed (
    id                bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    feed_name         text NOT NULL,
    partition_name    text NOT NULL,
    created_at        timestamptz NOT NULL DEFAULT now(),
    paused_at         timestamptz,
    paused_reason     text,
    paused_by         text,
    -- A partition or a replay
    version           bigint NOT NULL DEFAULT 0, -- changes with the position, so that a poll cannot overwrite a seek
    cursor_value      text,
    lower_cursor      text, -- where a backward scan or a replay starts or ends, and its other end
    upper_cursor      text,
    scanned           boolean NOT NULL DEFAULT false, -- the first backward scan is done
    completed_at      timestamptz,
    items_ingested    bigint NOT NULL DEFAULT 0,
    items_rejected    bigint NOT NULL DEFAULT 0,
    failures          integer NOT NULL DEFAULT 0,
    failing_since     timestamptz,
    last_error        text,
    last_polled_at    timestamptz,
    last_moved_at     timestamptz,
    replay_of         text, -- a replay: the partition it reads
    cancelled         boolean NOT NULL DEFAULT false,
    lease_id          uuid,        -- the turn that reads it. Whatever a turn changes has to match it
    leased_until      timestamptz, -- when another node may take it
    next_poll_at      timestamptz, -- null while it is read, unless somebody asked for another poll
    -- A feed
    skip_failing      integer NOT NULL DEFAULT 0, -- how many failing entries an operator allowed to be rejected
    history           jsonb NOT NULL DEFAULT '[]', -- the latest actions, newest first
    upstream_feeds    text[], -- upstream published feeds this feed consumes (DAG lineage)
    rate_tokens       double precision, -- cluster-wide token bucket
    rate_updated_at   timestamptz,
    -- A published feed: how far its events are numbered and deleted
    last_position     bigint NOT NULL DEFAULT 0,
    trimmed_position  bigint NOT NULL DEFAULT 0,
    last_published_at timestamptz,
    CONSTRAINT feed_name_uq UNIQUE (feed_name, partition_name)
) WITH (fillfactor = 70);

-- Deduplication keys. The scope is the id of the partition's row, or minus the id for keys that are forgotten when the
-- pass or burst ends (DedupScope.RUN). The keeper walks the index to find keys that are too old, and needs no heap for it.
CREATE TABLE IF NOT EXISTS tidemark.feed_seen_key (
    scope      bigint NOT NULL,
    seen_at    timestamptz NOT NULL,
    dedup_key  text COLLATE "C" NOT NULL,
    PRIMARY KEY (scope, dedup_key) INCLUDE (seen_at)
);

CREATE SEQUENCE IF NOT EXISTS tidemark.feed_event_seq;

-- Events of published feeds. An event commits with a negative position, below those appended before it. The first reader
-- after that gives it the next positive one. Positions and published_at therefore grow in the order events became
-- visible, and a reader that has passed a position cannot miss an event that commits later.
CREATE TABLE IF NOT EXISTS tidemark.feed_event (
    log           bigint NOT NULL, -- the published feed's id in tidemark.feed
    position      bigint NOT NULL DEFAULT -nextval('tidemark.feed_event_seq'),
    event_id      uuid NOT NULL,
    appended_at   timestamptz NOT NULL,
    published_at  timestamptz,
    event_key     text,
    content_type  text NOT NULL,
    payload       bytea NOT NULL,
    headers       text[], -- names and values in turn, such as a trace id
    PRIMARY KEY (log, position)
);

-- Exceptions and diagnostics: dead letters ('dead_letter'), parked shard keys ('parked'), and shadow diffs ('shadow_diff').
-- Partial indexes per kind keep each workload isolated so unused kinds take zero index pages.
CREATE TABLE IF NOT EXISTS tidemark.feed_issue (
    id              bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    kind            text NOT NULL,
    feed_name       text NOT NULL,
    partition_name  text NOT NULL,
    before_cursor   text,
    cursor_value    text,
    error           text,
    created_at      timestamptz NOT NULL DEFAULT now(),
    -- Parked shard keys (kind = 'parked')
    shard_key       text,
    attempts        integer,
    next_retry_at   timestamptz,
    -- Shadow diffs (kind = 'shadow_diff')
    baseline_feed   text,
    baseline_hash   text,
    shadow_hash     text
);

-- Dead letters: an entry that fails again, as in a replay, is still one. Hashed, as a cursor may be longer than an index can hold.
CREATE UNIQUE INDEX IF NOT EXISTS feed_issue_dead_letter_uq
    ON tidemark.feed_issue (feed_name, partition_name, md5(cursor_value))
    WHERE kind = 'dead_letter';
CREATE INDEX IF NOT EXISTS feed_issue_dead_letter_newest
    ON tidemark.feed_issue (feed_name, id)
    WHERE kind = 'dead_letter';
CREATE INDEX IF NOT EXISTS feed_issue_dead_letter_oldest
    ON tidemark.feed_issue (created_at)
    WHERE kind = 'dead_letter';

-- Parked shard keys (KeyErrorPolicy.PARK_KEY)
CREATE INDEX IF NOT EXISTS feed_issue_parked_lookup
    ON tidemark.feed_issue (feed_name, partition_name, shard_key, id)
    WHERE kind = 'parked';
CREATE INDEX IF NOT EXISTS feed_issue_parked_due
    ON tidemark.feed_issue (feed_name, partition_name, next_retry_at, id)
    WHERE kind = 'parked';

-- Shadow diffs
CREATE INDEX IF NOT EXISTS feed_issue_shadow_recent
    ON tidemark.feed_issue (feed_name, id DESC)
    WHERE kind = 'shadow_diff';

INSERT INTO tidemark.feed_schema_version (version) VALUES (1) ON CONFLICT DO NOTHING;
