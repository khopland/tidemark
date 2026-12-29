-- Removes one parked entry once its retry succeeds inside the handler transaction.
DELETE FROM tidemark.feed_issue
WHERE id = :id::bigint AND feed_name = :feed::text AND kind IS NOT DISTINCT FROM 'parked'
