-- Finds the partition if this turn may still move it, as advance.sql asks, for what commits before the position does. It is locked
-- until that commits, so that nobody takes, moves or pauses it meanwhile. Run it last: renewing the lease waits for it.
-- Not a join with the feed's row, which Postgres 19 reads more pages to plan than to run.
SELECT p.id
FROM tidemark.feed p
WHERE p.id = :id::bigint AND p.version = :version::bigint AND p.lease_id = :lease::uuid AND p.paused_at IS NULL AND p.completed_at IS NULL
  AND (SELECT f.paused_at IS NULL FROM tidemark.feed f WHERE f.feed_name = p.feed_name AND f.partition_name = '')
FOR SHARE OF p
