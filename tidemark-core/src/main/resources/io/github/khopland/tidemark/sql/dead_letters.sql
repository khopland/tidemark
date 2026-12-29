-- The newest dead letters of a feed or one of its partitions, or the one with an id. The limit is a subselect because of
-- prune_keys.sql.
SELECT d.id, d.partition_name, d.before_cursor, d.cursor_value, d.error, d.created_at AS failed_at
FROM tidemark.feed_issue d
WHERE d.kind = 'dead_letter' AND d.feed_name = :feed::text AND (:partition::text IS NULL OR d.partition_name = :partition::text)
  AND d.id <= COALESCE(:id::bigint, 9223372036854775807) AND d.id >= COALESCE(:id::bigint, 0)
ORDER BY d.feed_name DESC, d.id DESC
LIMIT (SELECT :limit::int)
