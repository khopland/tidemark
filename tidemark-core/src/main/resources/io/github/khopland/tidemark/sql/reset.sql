WITH events AS (DELETE FROM tidemark.feed_event), keys AS (DELETE FROM tidemark.feed_seen_key),
     letters AS (DELETE FROM tidemark.feed_dead_letter), parked AS (DELETE FROM tidemark.feed_parked_key)
DELETE FROM tidemark.feed
