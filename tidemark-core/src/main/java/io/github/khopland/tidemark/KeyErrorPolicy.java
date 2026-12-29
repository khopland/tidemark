package io.github.khopland.tidemark;

/**
 * How a keyed feed handles an error on a specific shard key ({@link FeedSpec#keyBy}).
 */
public enum KeyErrorPolicy {
    /** Default: roll back and retry/bisect the page normally. */
    FAIL_PAGE,
    /**
     * Zero head-of-line blocking: isolate the failing key (and any subsequent entries for that same
     * key) into {@code tidemark.feed_parked_key} with backoff, while all other keys commit and the
     * partition cursor advances normally.
     */
    PARK_KEY
}
