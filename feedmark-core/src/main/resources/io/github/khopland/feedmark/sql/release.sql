-- Ends a turn. A poll that somebody asked for meanwhile stays, as this turn may have been too early to see why. What was found
-- to be empty has nothing wrong with it, unless it was moved since.
UPDATE feedmark.feed p
SET lease_id = NULL, leased_until = NULL,
    next_poll_at = LEAST(p.next_poll_at, :now + interval '1 microsecond' * :delay_us::bigint),
    last_polled_at = CASE WHEN :polled::boolean THEN :now ELSE p.last_polled_at END,
    failures = CASE WHEN :polled::boolean AND p.version = :version::bigint THEN 0 ELSE p.failures END,
    failing_since = CASE WHEN :polled::boolean AND p.version = :version::bigint THEN NULL ELSE p.failing_since END,
    last_error = CASE WHEN :polled::boolean AND p.version = :version::bigint THEN NULL ELSE p.last_error END
WHERE p.id = :id::bigint AND p.lease_id = :lease::uuid
