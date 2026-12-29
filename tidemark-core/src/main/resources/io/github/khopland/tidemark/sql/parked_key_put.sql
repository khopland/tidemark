-- Parks a failing (or queued behind a failing) entry for a shard key without blocking other keys.
INSERT INTO tidemark.feed_parked_key (
    feed_name, partition_name, shard_key, before_cursor, cursor_value, error, attempts, parked_at, next_retry_at
)
VALUES (
    :feed::text, :partition::text, :shard_key::text, :before_cursor::text, :cursor_value::text, :error::text, 1, :now,
    :now + interval '1 microsecond' * :retry_us::bigint
)
