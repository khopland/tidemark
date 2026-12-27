-- Feeds with their partitions and replays, or one of these
SELECT {{> columns}}
FROM feedmark.feed p
JOIN feedmark.feed f ON f.feed_name = p.feed_name AND f.partition_name = ''
WHERE {{which}}
ORDER BY p.feed_name, p.partition_name
