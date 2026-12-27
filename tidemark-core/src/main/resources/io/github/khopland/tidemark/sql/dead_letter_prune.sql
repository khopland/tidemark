DELETE FROM tidemark.feed_dead_letter d WHERE d.failed_at < :now - interval '90 days'
