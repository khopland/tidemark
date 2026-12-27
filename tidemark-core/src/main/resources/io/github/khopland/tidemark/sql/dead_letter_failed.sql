UPDATE tidemark.feed_dead_letter d SET error = :error::text, failed_at = :now WHERE d.id = :id::bigint
