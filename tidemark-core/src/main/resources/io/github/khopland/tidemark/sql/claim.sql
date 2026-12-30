-- Takes partitions and replays that are due, of each feed as many as this node has room for. Nobody else can move them until the
-- lease ends. A row that is locked is being taken by another node, or is just being moved.
-- Looking for them feed by feed costs a scan each, so it is only done for the feeds that one scan finds something of.
WITH ready AS MATERIALIZED (
    SELECT DISTINCT p.feed_name
    FROM tidemark.feed p
    WHERE p.feed_name = ANY(:feeds::text[]) AND p.partition_name <> '' AND p.paused_at IS NULL AND p.completed_at IS NULL
      AND (p.next_poll_at IS NULL OR p.next_poll_at <= :now) AND (p.leased_until IS NULL OR p.leased_until <= :now)
), due AS MATERIALIZED (
    SELECT d.id
    FROM unnest(:feeds::text[], :rooms::int[]) AS room(feed_name, places)
    JOIN ready ON ready.feed_name = room.feed_name
    JOIN tidemark.feed f ON f.feed_name = room.feed_name AND f.partition_name = '' AND f.paused_at IS NULL
    CROSS JOIN LATERAL (
        SELECT p.id
        FROM tidemark.feed p
        WHERE p.feed_name = room.feed_name AND {{> readable}}
          AND (p.next_poll_at IS NULL OR p.next_poll_at <= :now) AND (p.leased_until IS NULL OR p.leased_until <= :now)
        ORDER BY p.next_poll_at NULLS FIRST, p.id
        LIMIT room.places
        FOR UPDATE SKIP LOCKED
    ) d
)
UPDATE tidemark.feed p
SET lease_id = gen_random_uuid(), leased_until = :now + interval '1 microsecond' * :lease_us::bigint, next_poll_at = NULL
FROM due d, tidemark.feed f
WHERE p.id = d.id AND f.feed_name = p.feed_name AND f.partition_name = ''
RETURNING {{> columns}}
