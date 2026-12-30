-- Ends several turns as release.sql does, each if it still has its lease, and tells in how many microseconds each partition is
-- due. A row that somebody has locked is left out, as waiting for it with the others locked could end in a deadlock.
WITH ended AS MATERIALIZED (
    SELECT p.id, t.lease_id, t.version, t.polled, t.delay_us
    FROM unnest(:ids::bigint[], :leases::uuid[], :versions::bigint[], :polled::boolean[], :delays_us::bigint[])
        AS t(id, lease_id, version, polled, delay_us)
    JOIN tidemark.feed p ON p.id = t.id AND p.lease_id = t.lease_id
    FOR UPDATE OF p SKIP LOCKED
)
UPDATE tidemark.feed p
SET lease_id = NULL, leased_until = NULL,
    next_poll_at = LEAST(p.next_poll_at, :now + interval '1 microsecond' * e.delay_us),
    last_polled_at = CASE WHEN e.polled THEN :now ELSE p.last_polled_at END,
    failures = CASE WHEN e.polled AND p.version = e.version THEN 0 ELSE p.failures END,
    failing_since = CASE WHEN e.polled AND p.version = e.version THEN NULL ELSE p.failing_since END,
    last_error = CASE WHEN e.polled AND p.version = e.version THEN NULL ELSE p.last_error END
FROM ended e
WHERE p.id = e.id AND p.lease_id = e.lease_id
RETURNING e.lease_id, (extract(epoch FROM p.next_poll_at - :now) * 1000000)::bigint AS wait_us
