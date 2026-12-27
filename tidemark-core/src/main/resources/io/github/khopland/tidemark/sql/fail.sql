-- Counts a failed poll and ends the turn. A poll that somebody asked for meanwhile stays.
UPDATE tidemark.feed p
SET failures = p.failures + 1, failing_since = COALESCE(p.failing_since, :now), last_error = :error::text, last_polled_at = :now,
    lease_id = NULL, leased_until = NULL, next_poll_at = LEAST(p.next_poll_at, :now + interval '1 microsecond' * :delay_us::bigint)
WHERE p.id = :id::bigint AND p.lease_id = :lease::uuid
