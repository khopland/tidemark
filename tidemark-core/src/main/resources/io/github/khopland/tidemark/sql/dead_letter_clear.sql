DELETE FROM tidemark.feed_issue d
WHERE d.kind = 'dead_letter' AND d.feed_name = :feed::text AND (:partition::text IS NULL OR d.partition_name = :partition::text)
