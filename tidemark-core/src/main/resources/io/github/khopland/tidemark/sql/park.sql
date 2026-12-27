-- Ends a turn at a partition that the source doesn't have any more. It is due again once the source has it.
UPDATE tidemark.feed p
SET lease_id = NULL, leased_until = NULL, next_poll_at = 'infinity'
WHERE p.id = :id::bigint AND p.lease_id = :lease::uuid
