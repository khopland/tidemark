-- Returns the head (oldest) parked entry for each due shard key on this partition.
SELECT DISTINCT ON (shard_key)
    id, feed_name, partition_name, shard_key, before_cursor, cursor_value, error, attempts, created_at AS parked_at, next_retry_at
FROM tidemark.feed_issue
WHERE kind = 'parked' AND feed_name = :feed::text AND partition_name = :partition::text AND next_retry_at <= :now
ORDER BY shard_key, id
LIMIT :limit::int
