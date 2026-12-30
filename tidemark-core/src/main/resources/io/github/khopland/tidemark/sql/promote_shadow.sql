INSERT INTO tidemark.feed AS p (feed_name, partition_name, shadow_promoted, paused_at, paused_reason, paused_by)
VALUES (:feed::text, '', true, NULL, NULL, NULL)
ON CONFLICT (feed_name, partition_name) DO UPDATE
SET shadow_promoted = true,
    paused_at = NULL,
    paused_reason = NULL,
    paused_by = NULL,
    version = p.version + 1
