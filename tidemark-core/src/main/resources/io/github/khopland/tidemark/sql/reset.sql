WITH events AS (DELETE FROM tidemark.feed_event), keys AS (DELETE FROM tidemark.feed_seen_key),
     issues AS (DELETE FROM tidemark.feed_issue)
DELETE FROM tidemark.feed
