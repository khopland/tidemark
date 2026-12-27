package io.github.khopland.tidemark;


/**
 * How a feed's trouble affects aggregate health checks of the application. This library only carries the setting, for whoever
 * makes such a check from {@link FeedAdmin#statuses()}. {@link FeedOptions#healthOnError()} applies to failing partitions once
 * {@link FeedOptions#healthGracePeriod()} has passed, and {@link FeedOptions#healthOnPause()} to a paused feed or unfinished
 * paused partition once {@link FeedOptions#pauseGracePeriod()} has passed.
 */
public enum FeedHealthAction {

    /** Reports {@code DOWN}. */
    DOWN,

    /** Keeps health {@code UP} with detail {@code degraded=true}, unless another feed reports {@code DOWN}. */
    DEGRADED,

    /** Shows the feed in the health details without changing the status. */
    IGNORE
}
