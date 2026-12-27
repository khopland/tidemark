INSERT INTO tidemark.feed_dead_letter (feed_name, partition_name, before_cursor, cursor_value, error, failed_at)
VALUES (:feed::text, :partition::text, :before::text, :cursor::text, :error::text, :now)
ON CONFLICT (feed_name, partition_name, md5(cursor_value)) DO UPDATE
SET before_cursor = EXCLUDED.before_cursor, error = EXCLUDED.error, failed_at = EXCLUDED.failed_at
