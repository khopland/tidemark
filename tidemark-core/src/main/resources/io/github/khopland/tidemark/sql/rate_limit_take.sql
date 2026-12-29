-- Atomically consumes 1 token from a feed's cluster-wide token bucket if available.
-- Uses milli-permits (bigint / 1000.0) so all parameters use standard Db types.
WITH params AS (
    SELECT (:capacity_milli::bigint / 1000.0)::double precision AS cap,
           (:rate_per_sec_milli::bigint / 1000.0)::double precision AS rate
),
taken AS (
    INSERT INTO tidemark.feed_rate_limit (feed_name, tokens, updated_at)
    SELECT :feed::text, p.cap - 1.0, :now
    FROM params p
    ON CONFLICT (feed_name) DO UPDATE
    SET tokens = LEAST((SELECT cap FROM params),
                       tidemark.feed_rate_limit.tokens
                       + EXTRACT(EPOCH FROM (:now - tidemark.feed_rate_limit.updated_at))
                         * (SELECT rate FROM params)) - 1.0,
        updated_at = :now
    WHERE LEAST((SELECT cap FROM params),
                tidemark.feed_rate_limit.tokens
                + EXTRACT(EPOCH FROM (:now - tidemark.feed_rate_limit.updated_at))
                  * (SELECT rate FROM params)) >= 1.0
    RETURNING true AS allowed, 0::bigint AS retry_after_ms
)
SELECT allowed, retry_after_ms FROM taken
UNION ALL
SELECT false AS allowed,
       GREATEST(10::bigint,
           CEIL(((1.0 - LEAST(p.cap, r.tokens + EXTRACT(EPOCH FROM (:now - r.updated_at)) * p.rate))
                 / p.rate) * 1000.0)::bigint) AS retry_after_ms
FROM tidemark.feed_rate_limit r, params p
WHERE r.feed_name = :feed::text
  AND NOT EXISTS (SELECT 1 FROM taken)
LIMIT 1
