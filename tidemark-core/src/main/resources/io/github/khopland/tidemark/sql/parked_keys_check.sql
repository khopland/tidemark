-- Returns which of the candidate shard keys currently have parked entries on this partition.
SELECT DISTINCT shard_key
FROM tidemark.feed_issue
WHERE kind = 'parked' AND feed_name = :feed::text AND partition_name = :partition::text AND shard_key = ANY(:keys::text[])
