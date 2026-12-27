DELETE FROM tidemark.feed_dead_letter d
WHERE d.feed_name = :feed::text AND (:partition::text IS NULL OR d.partition_name = :partition::text)
