-- Records a failed retry attempt for a parked shard key, backing off all queued entries for that key together.
UPDATE tidemark.feed_issue
SET attempts = attempts + 1, error = :error::text, next_retry_at = :now + interval '1 microsecond' * :retry_us::bigint
WHERE kind = 'parked' AND feed_name = :feed::text AND partition_name = :partition::text AND shard_key = :shard_key::text
