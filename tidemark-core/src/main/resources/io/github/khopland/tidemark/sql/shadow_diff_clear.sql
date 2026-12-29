DELETE FROM tidemark.feed_issue
WHERE kind = 'shadow_diff' AND feed_name = :shadow::text
