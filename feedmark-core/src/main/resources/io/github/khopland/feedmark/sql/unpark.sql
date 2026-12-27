UPDATE feedmark.feed p
SET next_poll_at = :now
WHERE p.feed_name = :feed::text AND p.partition_name = ANY(:partitions::text[]) AND p.next_poll_at = 'infinity'
