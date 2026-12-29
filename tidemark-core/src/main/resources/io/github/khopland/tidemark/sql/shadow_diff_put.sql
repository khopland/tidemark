INSERT INTO tidemark.feed_issue (kind, feed_name, baseline_feed, partition_name, cursor_value, baseline_hash, shadow_hash, error, created_at)
VALUES ('shadow_diff', :shadow::text, :baseline::text, :partition::text, :cursor::text, :baseline_hash::text, :shadow_hash::text, :detail::text, :now)
