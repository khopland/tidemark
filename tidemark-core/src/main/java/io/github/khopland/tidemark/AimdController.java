package io.github.khopland.tidemark;

import java.util.concurrent.atomic.AtomicInteger;

/**
 * Thread-safe AIMD (Additive-Increase / Multiplicative-Decrease) page-size controller per feed.
 */
final class AimdController {

    private final Backpressure.Aimd config;
    private final AtomicInteger pageSize;

    AimdController(Backpressure.Aimd config, int initialPageSize) {
        this.config = config;
        int clamped = Math.max(config.minPageSize(), Math.min(config.maxPageSize(), initialPageSize));
        this.pageSize = new AtomicInteger(clamped);
    }

    int pageSize() {
        return pageSize.get();
    }

    void recordSuccess(long durationNanos, int rawEntries) {
        long target = config.targetLatency().toNanos();
        if (durationNanos > target * 2L) {
            decrease();
        } else if (durationNanos <= target && rawEntries > 0) {
            increase();
        }
    }

    void recordFailure() {
        decrease();
    }

    private void increase() {
        pageSize.updateAndGet(cur -> Math.min(config.maxPageSize(), cur + Math.max(1, cur / 10)));
    }

    private void decrease() {
        pageSize.updateAndGet(cur -> Math.max(config.minPageSize(), Math.max(1, cur / 2)));
    }
}
