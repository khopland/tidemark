SELECT id, feed_name AS shadow_feed, baseline_feed, partition_name, cursor_value, baseline_hash, shadow_hash, error AS detail, created_at AS detected_at
FROM tidemark.feed_issue
WHERE kind = 'shadow_diff' AND feed_name = :shadow::text
ORDER BY id DESC
LIMIT :limit::int
