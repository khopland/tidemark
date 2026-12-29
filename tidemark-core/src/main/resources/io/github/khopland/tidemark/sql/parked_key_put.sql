-- Parks a failing (or queued behind a failing) entry for a shard key without blocking other keys.
INSERT INTO tidemark.feed_issue (
    kind, feed_name, partition_name, shard_key, before_cursor, cursor_value, error, attempts, created_at, next_retry_at
)
VALUES (
    'parked', :feed::text, :partition::text, :shard_key::text, :before_cursor::text, :cursor_value::text, :error::text, 1, :now,
    :now + interval '1 microsecond' * :retry_us::bigint
)
