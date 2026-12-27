p.partition_name <> '' AND p.paused_at IS NULL AND p.completed_at IS NULL
  AND NOT EXISTS (SELECT 1 FROM feedmark.feed s
                  WHERE s.feed_name = p.feed_name AND s.partition_name = p.replay_of AND s.paused_at IS NOT NULL)
