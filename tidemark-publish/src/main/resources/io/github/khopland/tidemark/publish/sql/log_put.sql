INSERT INTO tidemark.feed_log (feed_name)
SELECT v.feed_name
FROM unnest(:names::text[]) AS v(feed_name)
ORDER BY v.feed_name
ON CONFLICT (feed_name) DO NOTHING
