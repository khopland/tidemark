-- Keeps out other numbering and deleting while there are events to number. A later statement looks them up, because this
-- one's snapshot has not seen what the previous holder of the lock numbered.
SELECT set_config('tidemark_log.id', f.id::text, true)
FROM (SELECT f.id FROM tidemark.feed_log f
      WHERE f.id = :log::bigint
        AND EXISTS (SELECT 1 FROM tidemark.feed_event e WHERE e.log = :log::bigint AND e.position < 0)
      FOR NO KEY UPDATE) f
