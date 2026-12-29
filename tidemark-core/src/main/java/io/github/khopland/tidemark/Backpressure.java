package io.github.khopland.tidemark;

import java.time.Duration;
import java.util.Objects;

/**
 * Adaptive page-size backpressure strategy for a feed.
 */
public sealed interface Backpressure {

    None NONE = new None();

    /** Fixed page size configured in {@link FeedOptions#pageSize()}. */
    record None() implements Backpressure {}

    /**
     * Additive-Increase / Multiplicative-Decrease (AIMD) controller that grows page sizes when pages
     * complete within {@code targetLatency} and halves them on latency spikes or transient errors.
     */
    record Aimd(int minPageSize, int maxPageSize, Duration targetLatency) implements Backpressure {
        public Aimd {
            if (minPageSize < 1) {
                throw new IllegalArgumentException("minPageSize must be >= 1, not " + minPageSize);
            }
            if (maxPageSize < minPageSize) {
                throw new IllegalArgumentException("maxPageSize (" + maxPageSize + ") must be >= minPageSize (" + minPageSize + ")");
            }
            Objects.requireNonNull(targetLatency, "targetLatency");
            if (!targetLatency.isPositive()) {
                throw new IllegalArgumentException("targetLatency must be > 0, not " + targetLatency);
            }
        }
    }

    /** Disables adaptive backpressure (uses fixed {@link FeedOptions#pageSize()}). */
    static Backpressure none() {
        return NONE;
    }

    /** Default AIMD backpressure (10..500 entries, targeting 250ms per page). */
    static Backpressure aimd() {
        return new Aimd(10, 500, Duration.ofMillis(250));
    }

    /** Custom AIMD backpressure bounds and latency target. */
    static Backpressure aimd(int minPageSize, int maxPageSize, Duration targetLatency) {
        return new Aimd(minPageSize, maxPageSize, targetLatency);
    }
}
