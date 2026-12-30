-- Named, as a script that adds a column would otherwise fail the statements that running nodes have prepared
p.id, p.feed_name, p.partition_name, p.replay_of, p.version, p.cursor_value, p.lower_cursor, p.upper_cursor, p.scanned,
p.completed_at, p.cancelled, p.items_ingested, p.items_rejected, p.failures, p.failing_since, p.last_error, p.last_polled_at,
p.last_moved_at, p.created_at, p.paused_at, p.paused_reason, p.paused_by, p.lease_id,
COALESCE(p.next_poll_at = 'infinity', false) AS parked,
(extract(epoch FROM :now - COALESCE(p.last_moved_at, p.created_at)) * 1000)::bigint AS quiet_ms,
f.skip_failing AS skips,
f.shadow_promoted AS shadow_promoted,
-- What a replay reads is its partition, so that holds it too
(f.paused_at IS NOT NULL OR EXISTS (
    SELECT 1 FROM tidemark.feed s
    WHERE s.feed_name = p.feed_name AND s.partition_name = p.replay_of AND s.paused_at IS NOT NULL)) AS feed_paused
