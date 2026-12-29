-- Discards all parked entries for a shard key on a feed (optionally narrowed to a partition).
DELETE FROM tidemark.feed_issue
WHERE kind = 'parked' AND feed_name = :feed::text AND shard_key = :shard_key::text AND (:partition::text IS NULL OR partition_name = :partition::text)
