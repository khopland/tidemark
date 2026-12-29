-- Removes one parked entry once its retry succeeds inside the handler transaction.
DELETE FROM tidemark.feed_parked_key
WHERE feed_name = :feed::text AND id = :id::bigint
