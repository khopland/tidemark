SELECT d.feed_name, count(*) AS letters FROM tidemark.feed_issue d WHERE d.kind = 'dead_letter' AND d.feed_name = ANY(:feeds::text[]) GROUP BY d.feed_name
