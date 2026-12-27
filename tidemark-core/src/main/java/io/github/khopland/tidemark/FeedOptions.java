package io.github.khopland.tidemark;

import java.time.Duration;
import java.util.Objects;
import java.util.concurrent.ThreadLocalRandom;

/**
 * How a feed is polled and what its health counts for, set in {@link FeedHandler#configure}.
 *
 * @param startPaused            whether the feed starts paused the first time it is registered
 * @param dedupRetention         how long after an entry was last seen its deduplication key is kept, give or take a day;
 *                               an entry that comes back after that is taken for a new one
 * @param healthOnError          what a failing partition does to the application's health
 * @param healthGracePeriod      how long a partition may fail before that
 * @param maxConsecutiveFailures pause a partition after this many failures in a row (0 = never)
 * @param retryBackoff           how long a partition waits after its first failed poll; twice as long after each one more
 * @param maxRetryBackoff        the longest it waits
 * @param healthOnPause          what a paused feed, or paused partition that isn't completed, does to the health
 * @param pauseGracePeriod       how long a pause may last before that
 */
public record FeedOptions(
    int pageSize,
    Duration pollInterval,
    int concurrency,
    PoisonPolicy poisonPolicy,
    boolean startPaused,
    Duration dedupRetention,
    DedupScope dedupScope,
    FeedHealthAction healthOnError,
    Duration healthGracePeriod,
    int maxConsecutiveFailures,
    Duration retryBackoff,
    Duration maxRetryBackoff,
    FeedHealthAction healthOnPause,
    Duration pauseGracePeriod
) {

    public FeedOptions {
        check(pageSize >= 1, "pageSize must be >= 1", pageSize);
        check(pollInterval.isPositive(), "pollInterval must be > 0", pollInterval);
        check(concurrency >= 1, "concurrency must be >= 1", concurrency);
        check(dedupRetention.isPositive(), "dedupRetention must be > 0", dedupRetention);
        check(!healthGracePeriod.isNegative(), "healthGracePeriod must be >= 0", healthGracePeriod);
        check(maxConsecutiveFailures >= 0, "maxConsecutiveFailures must be >= 0", maxConsecutiveFailures);
        check(retryBackoff.isPositive(), "retryBackoff must be > 0", retryBackoff);
        check(maxRetryBackoff.compareTo(retryBackoff) >= 0, "maxRetryBackoff must be >= retryBackoff", maxRetryBackoff);
        check(!pauseGracePeriod.isNegative(), "pauseGracePeriod must be >= 0", pauseGracePeriod);
        Objects.requireNonNull(poisonPolicy, "poisonPolicy");
        Objects.requireNonNull(dedupScope, "dedupScope");
        Objects.requireNonNull(healthOnError, "healthOnError");
        Objects.requireNonNull(healthOnPause, "healthOnPause");
    }

    private static void check(boolean ok, String rule, Object value) {
        if (!ok) {
            throw new IllegalArgumentException(rule + ", not " + value);
        }
    }

    /** How long to wait after this many failures in a row, give or take a fifth, so that partitions don't fail in step. */
    Duration backoff(int failures) {
        double nanos = Math.min((double) retryBackoff.toNanos() * Math.pow(2, Math.max(0, failures - 1)), (double) maxRetryBackoff.toNanos());
        return Duration.ofNanos((long) (nanos * ThreadLocalRandom.current().nextDouble(0.8, 1.2)));
    }

    public static Builder builder() {
        return new Builder();
    }

    public static final class Builder {
        private int pageSize = 500;
        private Duration pollInterval = Duration.ofSeconds(5);
        private int concurrency = 4;
        private PoisonPolicy poisonPolicy = PoisonPolicy.HALT;
        private boolean startPaused;
        private Duration dedupRetention = Duration.ofDays(90);
        private DedupScope dedupScope = DedupScope.PERSISTENT;
        private FeedHealthAction healthOnError = FeedHealthAction.DOWN;
        private Duration healthGracePeriod = Duration.ZERO;
        private int maxConsecutiveFailures;
        private Duration retryBackoff = Duration.ofSeconds(1);
        private Duration maxRetryBackoff = Duration.ofMinutes(5);
        private FeedHealthAction healthOnPause = FeedHealthAction.IGNORE;
        private Duration pauseGracePeriod = Duration.ZERO;

        private Builder() {}

        /**
         * How many entries are read, and handled in one transaction, at a time (default 500). Larger pages are faster.
         * Set a smaller one if the handler is slow, or if the source refuses to give so many.
         */
        public Builder pageSize(int pageSize) {
            this.pageSize = pageSize;
            return this;
        }

        /** How long a partition with nothing new waits before it is read again (default 5 s). */
        public Builder pollInterval(Duration pollInterval) {
            this.pollInterval = pollInterval;
            return this;
        }

        /** How many partitions each node reads at a time (default 4). */
        public Builder concurrency(int concurrency) {
            this.concurrency = concurrency;
            return this;
        }

        /** What happens to an entry whose handler fails (default {@link PoisonPolicy#HALT}). */
        public Builder poisonPolicy(PoisonPolicy poisonPolicy) {
            this.poisonPolicy = poisonPolicy;
            return this;
        }

        /** Whether the feed starts paused the first time it is registered (default false). */
        public Builder startPaused(boolean startPaused) {
            this.startPaused = startPaused;
            return this;
        }

        /**
         * How long after an entry was last seen its {@link FeedHandler#dedupKey deduplication key} is kept,
         * give or take a day (default 90 days).
         */
        public Builder dedupRetention(Duration dedupRetention) {
            this.dedupRetention = dedupRetention;
            return this;
        }

        /** How long deduplication keys count (default {@link DedupScope#PERSISTENT}). */
        public Builder dedupScope(DedupScope dedupScope) {
            this.dedupScope = dedupScope;
            return this;
        }

        /** What a failing partition does to the application's health (default {@link FeedHealthAction#DOWN}). */
        public Builder healthOnError(FeedHealthAction healthOnError) {
            this.healthOnError = healthOnError;
            return this;
        }

        /** How long a partition may fail before {@link #healthOnError} applies (default 0). */
        public Builder healthGracePeriod(Duration healthGracePeriod) {
            this.healthGracePeriod = healthGracePeriod;
            return this;
        }

        /** Pauses a partition after this many failed polls in a row (default 0, never). */
        public Builder maxConsecutiveFailures(int maxConsecutiveFailures) {
            this.maxConsecutiveFailures = maxConsecutiveFailures;
            return this;
        }

        /**
         * How long a partition waits after a failed poll: {@code first}, and twice as long after each one more, up to
         * {@code max}, give or take a fifth (default 1 s up to 5 min). It is retried forever, unless
         * {@link #maxConsecutiveFailures} or {@link FeedHandler#stopOnError} pauses it.
         */
        public Builder retryBackoff(Duration first, Duration max) {
            this.retryBackoff = first;
            this.maxRetryBackoff = max;
            return this;
        }

        /** What a pause does to the application's health (default {@link FeedHealthAction#IGNORE}). */
        public Builder healthOnPause(FeedHealthAction healthOnPause) {
            this.healthOnPause = healthOnPause;
            return this;
        }

        /** How long a pause may last before {@link #healthOnPause} applies (default 0). */
        public Builder pauseGracePeriod(Duration pauseGracePeriod) {
            this.pauseGracePeriod = pauseGracePeriod;
            return this;
        }

        public FeedOptions build() {
            return new FeedOptions(pageSize, pollInterval, concurrency, poisonPolicy, startPaused, dedupRetention, dedupScope,
                healthOnError, healthGracePeriod, maxConsecutiveFailures, retryBackoff, maxRetryBackoff, healthOnPause, pauseGracePeriod);
        }
    }
}
