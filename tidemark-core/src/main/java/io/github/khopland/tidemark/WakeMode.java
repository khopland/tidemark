package io.github.khopland.tidemark;

/**
 * How a {@link Feeds} node discovers cross-node wakeups (such as a published event appended on
 * another node, or an operator calling {@code resume}/{@code pollNow}).
 */
public enum WakeMode {
    /**
     * Uses one multiplexed Postgres {@code LISTEN} connection per JVM for sub-10ms cross-node
     * wakeups and low idle polling, automatically falling back to {@link #POLL_ONLY} if the
     * database connection is behind a transaction pooler (such as PgBouncer) or drops repeatedly.
     */
    AUTO_LISTEN,
    /**
     * Pure polling without any dedicated {@code LISTEN} connection (1s max cross-node wakeup delay).
     */
    POLL_ONLY
}
