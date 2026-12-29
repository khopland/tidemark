-- Clears parked entries for a feed (or partition) on reset.
DELETE FROM tidemark.feed_parked_key
WHERE feed_name = :feed::text AND (:partition::text IS NULL OR partition_name = :partition::text)
