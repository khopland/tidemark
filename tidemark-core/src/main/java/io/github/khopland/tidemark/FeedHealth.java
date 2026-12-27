package io.github.khopland.tidemark;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.stream.Collectors;

import org.jspecify.annotations.Nullable;

/**
 * How the feeds of an application are doing, from {@link Feeds#health()}. It is about the feeds and not the node: every node with
 * the same feeds says the same, apart from {@link Status#STOPPED} and sources that this node can't reach.
 *
 * @param status   the worst that the problems do, as the options of their feeds say
 * @param problems what is wrong, also what does nothing to the status
 * @param error    why the database couldn't be asked, which is {@link Status#DOWN}
 */
public record FeedHealth(Status status, List<Problem> problems, @Nullable String error) {

    public enum Status {
        UP,
        /** A feed has a problem that {@link FeedHealthAction#DEGRADED} is set for, and none has a worse one. */
        DEGRADED,
        DOWN,
        /** The feeds have not been started on this node, or are closed. */
        STOPPED
    }

    public enum Kind {
        /** Its polls fail, or its source can't tell which partitions it has. See {@link FeedOptions#healthOnError()}. */
        FAILING,
        /** It is paused. See {@link FeedOptions#healthOnPause()}. */
        PAUSED
    }

    /**
     * Something wrong with a feed.
     *
     * @param partition the partition, or null for the whole feed
     * @param effect    what it does to the status: {@link FeedHealthAction#IGNORE} until the grace period of the feed is over
     * @param since     when it began
     * @param detail    the last error, or who paused it and why
     */
    public record Problem(String feed, @Nullable String partition, Kind kind, FeedHealthAction effect, Instant since, @Nullable String detail) {}

    public FeedHealth {
        Objects.requireNonNull(status, "status");
        problems = List.copyOf(problems);
    }

    /** True for {@link Status#UP} and {@link Status#DEGRADED}, for a check that only knows yes and no. */
    public boolean ok() {
        return status == Status.UP || status == Status.DEGRADED;
    }

    static FeedHealth stopped() {
        return new FeedHealth(Status.STOPPED, List.of(), null);
    }

    static FeedHealth unknown(FeedException e) {
        return new FeedHealth(Status.DOWN, List.of(), e.getCause() != null ? e.getMessage() + ": " + e.getCause().getMessage() : e.getMessage());
    }

    /** @param rows the rows of these feeds, their partitions and replays */
    static FeedHealth of(Collection<? extends Feed<?>> feeds, List<FeedRow> rows, Instant now) {
        Map<String, List<FeedRow>> byFeed = rows.stream().collect(Collectors.groupingBy(FeedRow::feed));
        List<Problem> problems = new ArrayList<>();
        for (Feed<?> feed : feeds) {
            Feed.Unlisted unlisted = feed.unlisted();
            if (unlisted != null) {
                add(problems, feed, null, Kind.FAILING, now.minus(unlisted.lasted()), unlisted.error(), now);
            }
            for (FeedRow row : byFeed.getOrDefault(feed.name(), List.of())) {
                if (row.isReplay()) {
                    continue;
                }
                String partition = row.isPartition() ? row.partition() : null;
                if (row.failingSince() != null && row.completedAt() == null) {
                    add(problems, feed, partition, Kind.FAILING, row.failingSince(), row.lastError(), now);
                }
                if (row.pausedAt() != null && row.completedAt() == null) {
                    String by = row.pausedBy();
                    String reason = row.pausedReason();
                    add(problems, feed, partition, Kind.PAUSED, row.pausedAt(), by != null && reason != null ? by + ": " + reason
                        : reason != null ? reason : by, now);
                }
            }
        }
        Status status = problems.stream().anyMatch(p -> p.effect() == FeedHealthAction.DOWN) ? Status.DOWN
            : problems.stream().anyMatch(p -> p.effect() == FeedHealthAction.DEGRADED) ? Status.DEGRADED : Status.UP;
        return new FeedHealth(status, problems, null);
    }

    private static void add(
        List<Problem> problems, Feed<?> feed, @Nullable String partition, Kind kind, Instant since, @Nullable String detail, Instant now
    ) {
        FeedOptions options = feed.options();
        Duration grace = kind == Kind.FAILING ? options.healthGracePeriod() : options.pauseGracePeriod();
        FeedHealthAction effect = kind == Kind.FAILING ? options.healthOnError() : options.healthOnPause();
        boolean past = grace.isZero() || Duration.between(since, now).compareTo(grace) >= 0;
        problems.add(new Problem(feed.name(), partition, kind, past ? effect : FeedHealthAction.IGNORE, since, detail));
    }
}
