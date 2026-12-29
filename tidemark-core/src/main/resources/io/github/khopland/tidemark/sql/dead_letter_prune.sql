DELETE FROM tidemark.feed_issue d WHERE d.kind = 'dead_letter' AND d.created_at < :now - interval '90 days'
