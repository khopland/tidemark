-- Deletes a dead letter, which only one transaction can
DELETE FROM tidemark.feed_dead_letter d WHERE d.id = :id::bigint AND d.feed_name = :feed::text
