-- Forgets the keys of a run, if this turn still reads the partition. By the id itself, so that the planner knows how few they
-- are.
DELETE FROM feedmark.feed_seen_key k
WHERE k.scope = -:id::bigint
  AND EXISTS (SELECT 1 FROM feedmark.feed p WHERE p.id = :id::bigint AND p.version = :version::bigint AND p.lease_id = :lease::uuid)
