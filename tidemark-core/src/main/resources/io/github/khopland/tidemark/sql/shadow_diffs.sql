SELECT id, shadow_feed, baseline_feed, partition_name, cursor_value, baseline_hash, shadow_hash, detail, detected_at
FROM tidemark.feed_shadow_diff
WHERE shadow_feed = :shadow::text
ORDER BY id DESC
LIMIT :limit::int
