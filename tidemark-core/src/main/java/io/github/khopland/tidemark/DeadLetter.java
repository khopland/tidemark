package io.github.khopland.tidemark;

import java.time.Instant;

import org.jspecify.annotations.Nullable;

/**
 * An entry that a feed passed by, because handling it failed and {@link PoisonPolicy#DEAD_LETTER} or
 * {@link FeedClient#skipFailing()} allowed that. It is listed until it is handled by {@link FeedClient#retryDeadLetter}, is
 * discarded, or is 90 days old.
 *
 * @param cursor   the position after the entry, or null if it can't be read again: it came from an
 *                 {@link io.github.khopland.tidemark.source.AckSource}, or its source is not
 *                 {@link io.github.khopland.tidemark.source.Bounded}
 * @param error    why it failed the last time
 * @param failedAt when that was
 */
public record DeadLetter(long id, String feed, String partition, @Nullable String cursor, String error, Instant failedAt) {

    /** Whether the feed can read the entry again. The source may have deleted it, though. */
    public boolean retryable() {
        return cursor != null;
    }
}
