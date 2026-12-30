-- The tables for feed publishing (tidemark-publish). Only created by applications that publish feeds.
-- Written for the schema "tidemark", which is replaced by the one that is configured.

CREATE TABLE IF NOT EXISTS tidemark.feed_publish_schema_version (
    version     integer PRIMARY KEY,
    applied_at  timestamptz NOT NULL DEFAULT now()
);

-- One row per published feed: how far its events are numbered and deleted.
CREATE TABLE IF NOT EXISTS tidemark.feed_log (
    id                bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    feed_name         text NOT NULL UNIQUE,
    created_at        timestamptz NOT NULL DEFAULT now(),
    last_position     bigint NOT NULL DEFAULT 0,
    trimmed_position  bigint NOT NULL DEFAULT 0,
    last_published_at timestamptz
) WITH (fillfactor = 70);

CREATE SEQUENCE IF NOT EXISTS tidemark.feed_event_seq;

-- Events of published feeds. An event commits with a negative position, below those appended before it. The first reader
-- after that gives it the next positive one. Positions and published_at therefore grow in the order events became
-- visible, and a reader that has passed a position cannot miss an event that commits later.
CREATE TABLE IF NOT EXISTS tidemark.feed_event (
    log           bigint NOT NULL, -- the published feed's id in tidemark.feed_log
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

INSERT INTO tidemark.feed_publish_schema_version (version) VALUES (1) ON CONFLICT DO NOTHING;
