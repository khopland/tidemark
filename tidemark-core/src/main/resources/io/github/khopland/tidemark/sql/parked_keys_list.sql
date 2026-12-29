-- Lists parked key entries for a feed (optionally narrowed to a partition), oldest first.
SELECT id, feed_name, partition_name, shard_key, before_cursor, cursor_value, error, attempts, created_at AS parked_at, next_retry_at
FROM tidemark.feed_issue
WHERE kind = 'parked' AND feed_name = :feed::text AND (:partition::text IS NULL OR partition_name = :partition::text)
ORDER BY id
LIMIT :limit::int
