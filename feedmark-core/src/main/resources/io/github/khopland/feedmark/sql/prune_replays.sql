DELETE FROM feedmark.feed p
WHERE p.replay_of IS NOT NULL AND p.completed_at < :now - interval '30 days'
