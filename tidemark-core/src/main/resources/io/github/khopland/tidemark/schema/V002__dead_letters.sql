-- Entries that were passed by because handling them failed, or because their source could not decode them. The entry itself is
-- not here, but where to read it again: it is the one that ends at cursor_value, found by reading forward from before_cursor, or
-- backward from cursor_value if that is null. Both are null for what can't be read again, such as a message of a queue.
CREATE TABLE IF NOT EXISTS tidemark.feed_dead_letter (
    id              bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    feed_name       text NOT NULL,
    partition_name  text NOT NULL,
    before_cursor   text,
    cursor_value    text,
    error           text NOT NULL,
    failed_at       timestamptz NOT NULL
);
-- An entry that fails again, as in a replay, is still one. Hashed, as a cursor may be longer than an index can hold.
CREATE UNIQUE INDEX IF NOT EXISTS feed_dead_letter_uq
    ON tidemark.feed_dead_letter (feed_name, partition_name, md5(cursor_value));
CREATE INDEX IF NOT EXISTS feed_dead_letter_newest ON tidemark.feed_dead_letter (feed_name, id);
CREATE INDEX IF NOT EXISTS feed_dead_letter_oldest ON tidemark.feed_dead_letter (failed_at);

INSERT INTO tidemark.feed_schema_version (version) VALUES (2) ON CONFLICT DO NOTHING;
