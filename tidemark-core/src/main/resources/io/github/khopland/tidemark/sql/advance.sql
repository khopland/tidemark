-- Moves a partition or replay past a page, unless its lease was taken over, or somebody moved, paused or completed it since the
-- page was read. It can also give the partition back, as release.sql does, and then tells in how many microseconds that is due.
-- That counts from now and not from the start of the transaction, which is the handler's and may have taken long.
UPDATE tidemark.feed p
SET version = p.version + 1,
    cursor_value = :cursor::text,
    lower_cursor = :lower::text,
    upper_cursor = :upper::text,
    scanned = p.scanned OR :scanned::boolean,
    completed_at = CASE WHEN :completed::boolean THEN :now END,
    items_ingested = p.items_ingested + :ingested::int,
    items_rejected = p.items_rejected + :rejected::int,
    failures = CASE WHEN :healthy::boolean THEN 0 ELSE p.failures END,
    failing_since = CASE WHEN :healthy::boolean THEN NULL ELSE p.failing_since END,
    last_error = CASE WHEN :healthy::boolean THEN NULL ELSE p.last_error END,
    last_polled_at = :now,
    last_moved_at = CASE WHEN :ingested::int > 0 THEN :now ELSE p.last_moved_at END,
    lease_id = CASE WHEN NOT :give_back::boolean THEN p.lease_id END,
    leased_until = CASE WHEN NOT :give_back::boolean THEN p.leased_until END,
    next_poll_at = CASE WHEN :give_back::boolean THEN LEAST(p.next_poll_at, :clock + interval '1 microsecond' * :delay_us::bigint)
                        ELSE p.next_poll_at END
FROM tidemark.feed f
WHERE p.id = :id::bigint AND p.version = :version::bigint AND p.lease_id = :lease::uuid AND p.paused_at IS NULL AND p.completed_at IS NULL
  AND f.feed_name = p.feed_name AND f.partition_name = '' AND f.paused_at IS NULL
  AND (p.replay_of IS NULL OR NOT EXISTS (SELECT 1 FROM tidemark.feed s
                  WHERE s.feed_name = p.feed_name AND s.partition_name = p.replay_of AND s.paused_at IS NOT NULL))
RETURNING {{> columns}},
          (extract(epoch FROM p.next_poll_at - :clock) * 1000000)::bigint AS wait_us
