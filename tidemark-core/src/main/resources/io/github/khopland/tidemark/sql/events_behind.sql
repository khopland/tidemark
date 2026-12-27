SELECT GREATEST(f.last_position - :position::bigint, 0)
     + (SELECT count(*) FROM tidemark.feed_event e WHERE e.log = f.id AND e.position < 0)
FROM tidemark.feed f
WHERE f.id = :log::bigint
