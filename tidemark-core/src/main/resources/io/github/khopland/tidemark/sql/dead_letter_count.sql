SELECT d.feed_name, count(*) AS letters FROM tidemark.feed_dead_letter d WHERE d.feed_name = ANY(:feeds::text[]) GROUP BY d.feed_name
