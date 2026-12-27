-- How many microseconds from now something of each of these feeds is due, or no row for a feed where nothing is until somebody
-- changes that
SELECT p.feed_name,
       (extract(epoch FROM min(GREATEST(COALESCE(p.next_poll_at, :now), COALESCE(p.leased_until, :now))) - :now) * 1000000)::bigint AS wait_us
FROM tidemark.feed p
JOIN tidemark.feed f ON f.feed_name = p.feed_name AND f.partition_name = '' AND f.paused_at IS NULL
WHERE p.feed_name = ANY(:feeds::text[]) AND p.next_poll_at IS DISTINCT FROM 'infinity' AND {{> readable}}
GROUP BY p.feed_name
