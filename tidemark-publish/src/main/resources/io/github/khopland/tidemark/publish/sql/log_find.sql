SELECT id, feed_name
FROM tidemark.feed_log
WHERE feed_name = ANY(:names::text[])
ORDER BY feed_name
