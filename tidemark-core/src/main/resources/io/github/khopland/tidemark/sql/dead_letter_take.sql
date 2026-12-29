-- Deletes a dead letter, which only one transaction can. IS NOT DISTINCT FROM keeps the planner on the primary key.
DELETE FROM tidemark.feed_issue d
WHERE d.id = :id::bigint AND d.feed_name = :feed::text AND d.kind IS NOT DISTINCT FROM 'dead_letter'
