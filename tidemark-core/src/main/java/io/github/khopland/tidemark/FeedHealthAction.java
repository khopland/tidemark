package io.github.khopland.tidemark;


/**
 * What a feed's trouble does to {@link Feeds#health()}. {@link FeedOptions#healthOnError()} applies to failing partitions once
 * {@link FeedOptions#healthGracePeriod()} has passed, and {@link FeedOptions#healthOnPause()} to a paused feed or unfinished
 * paused partition once {@link FeedOptions#pauseGracePeriod()} has passed.
 */
public enum FeedHealthAction {

    /** Makes it {@link FeedHealth.Status#DOWN}. */
    DOWN,

    /** Makes it {@link FeedHealth.Status#DEGRADED}, unless something else makes it {@code DOWN}. */
    DEGRADED,

    /** Is listed among the problems, without changing the status. */
    IGNORE
}
