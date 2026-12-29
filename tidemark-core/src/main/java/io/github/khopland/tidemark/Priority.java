package io.github.khopland.tidemark;

/**
 * Scheduling priority for a feed on the {@link Dispatcher}. Higher-priority feeds are claimed first
 * so latency-sensitive feeds are never starved by low-priority backfills.
 */
public enum Priority {
    CRITICAL(5),
    HIGH(4),
    NORMAL(3),
    LOW(2),
    BACKFILL(1);

    private final int weight;

    Priority(int weight) {
        this.weight = weight;
    }

    /** Relative scheduling weight (higher is claimed first). */
    public int weight() {
        return weight;
    }
}
