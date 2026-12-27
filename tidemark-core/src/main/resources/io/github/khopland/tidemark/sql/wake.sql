-- Makes partitions of these feeds due now, or one of them, and their replays. One that is being read is due when that ends.
UPDATE tidemark.feed p
SET next_poll_at = :now
WHERE p.feed_name = ANY(:feeds::text[]) AND p.partition_name <> '' AND p.completed_at IS NULL
  AND (:partition::text IS NULL OR :partition::text IN (p.partition_name, p.replay_of))
  AND (p.next_poll_at > :now OR (p.next_poll_at IS NULL AND p.lease_id IS NOT NULL))
