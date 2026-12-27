-- Forgets the keys of a run. By the id itself, so that the planner knows how few they are.
DELETE FROM feedmark.feed_seen_key k WHERE k.scope = -:id::bigint
