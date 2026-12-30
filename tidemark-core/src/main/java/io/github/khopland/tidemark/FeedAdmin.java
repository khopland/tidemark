package io.github.khopland.tidemark;

import java.time.Duration;
import java.time.Instant;
import java.util.Collection;
import java.util.List;
import java.util.Objects;

/** Operates the feeds of an application by name, for dashboards and the like. Get it from {@link Feeds#admin()}. */
public final class FeedAdmin {

    /**
     * What {@link #snapshot} read.
     *
     * @param at the clock of the database when it was read
     */
    public record Snapshot(Instant at, List<FeedStatus> statuses) {
        public Snapshot {
            Objects.requireNonNull(at, "at");
            statuses = List.copyOf(statuses);
        }
    }

    private final Feeds feeds;
    private final Feeds.Running running;
    private final FeedStore store;

    FeedAdmin(Feeds feeds, Feeds.Running running, FeedStore store) {
        this.feeds = feeds;
        this.running = running;
        this.store = store;
    }

    /**
     * This API with a limit on how long each of its statements on the feed tables may run, rounded up to whole seconds;
     * one that takes longer fails. For callers that shouldn't wait on a slow query, or keep the database busy with it,
     * such as a dashboard or a metrics scrape. Reading a feed's source, as peeking does, is up to the source.
     */
    public FeedAdmin withQueryTimeout(Duration timeout) {
        return new FeedAdmin(feeds, running, store.withQueryTimeout(timeout));
    }

    /** @throws UnknownFeedException if no feed of this name is registered */
    public FeedClient<?> feed(String name) {
        return new FeedClient<>(feeds.require(name), running, store, null);
    }

    /**
     * The status of every feed, in the order they were registered. The lags of a source that takes more than five seconds
     * to tell them are unknown.
     */
    public List<FeedStatus> statuses() {
        return snapshot(true).statuses();
    }

    /**
     * The status of every feed, and the clock of the database, in one round trip.
     *
     * @param withLag whether to ask the sources for their lag too, as {@link #statuses()} does. It is unknown otherwise
     */
    public Snapshot snapshot(boolean withLag) {
        return snapshot(feeds.feeds(), withLag);
    }

    /** The same for some of the feeds. */
    public Snapshot snapshot(Collection<String> names, boolean withLag) {
        return snapshot(names.stream().<Feed<?>>map(feeds::require).toList(), withLag);
    }

    private Snapshot snapshot(List<Feed<?>> of, boolean withLag) {
        FeedStore.StatusData data = store.statusData(of.stream().map(Feed::name).toList());
        return new Snapshot(data.now(),
            Feed.statuses(of, data.rows(), data.deadLetters(), withLag ? Feed.LAG_TIMEOUT : Duration.ZERO));
    }

    /**
     * The database's clock, moved by {@link Feeds.Builder#clockOffset} in a test. The one to measure the
     * age of timestamps such as {@link PartitionStatus#lastMovedAt()} against, since every node shares it.
     */
    public Instant databaseNow() {
        return store.now();
    }
}
