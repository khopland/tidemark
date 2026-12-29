INSERT INTO tidemark.feed_issue (kind, feed_name, partition_name, before_cursor, cursor_value, error, created_at)
VALUES ('dead_letter', :feed::text, :partition::text, :before::text, :cursor::text, :error::text, :now)
ON CONFLICT (feed_name, partition_name, md5(cursor_value)) WHERE kind = 'dead_letter' DO UPDATE
SET before_cursor = EXCLUDED.before_cursor, error = EXCLUDED.error, created_at = EXCLUDED.created_at
