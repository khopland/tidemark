UPDATE tidemark.feed_issue d SET error = :error::text, created_at = :now
WHERE d.id = :id::bigint AND d.kind IS NOT DISTINCT FROM 'dead_letter'
