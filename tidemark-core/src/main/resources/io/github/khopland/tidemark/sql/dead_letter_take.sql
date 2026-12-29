-- Deletes a dead letter, which only one transaction can. Concatenating '' keeps the planner on the primary key instead of
-- scanning a partial index on kind when table statistics are stale.
DELETE FROM tidemark.feed_issue d
WHERE d.id = :id::bigint AND d.feed_name = :feed::text AND (d.kind || '') = 'dead_letter'
