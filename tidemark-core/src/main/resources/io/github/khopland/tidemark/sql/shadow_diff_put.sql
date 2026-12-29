INSERT INTO tidemark.feed_shadow_diff (shadow_feed, baseline_feed, partition_name, cursor_value, baseline_hash, shadow_hash, detail, detected_at)
VALUES (:shadow::text, :baseline::text, :partition::text, :cursor::text, :baseline_hash::text, :shadow_hash::text, :detail::text, :now)
