package io.github.khopland.tidemark.micrometer;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.function.ToDoubleFunction;

import io.github.khopland.tidemark.FeedAdmin;
import io.github.khopland.tidemark.FeedStatus;
import io.github.khopland.tidemark.Feeds;
import io.github.khopland.tidemark.PartitionStatus;

import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.MultiGauge;
import io.micrometer.core.instrument.Tags;
import io.micrometer.core.instrument.binder.MeterBinder;
import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * How the feeds are doing, as gauges. They come from the database, so every node with the same feeds says the same: take the
 * highest, not the sum.
 *
 * <pre>{@code
 * FeedMetrics metrics = new FeedMetrics(feeds);
 * metrics.bindTo(registry); // and close() it with the feeds
 * }</pre>
 *
 * <p>For each partition, with the tags {@code feed} and {@code partition}:
 * <ul>
 *   <li>{@value #LAG}: entries that are not read yet, for sources that can tell
 *   <li>{@value #FAILING}: 1 while its polls fail
 *   <li>{@value #FAILURES}: how many have failed in a row
 *   <li>{@value #PAUSED}: 1 while it or the feed is paused
 *   <li>{@value #CURSOR_AGE}: seconds since it moved. Grows too when there is nothing new
 * </ul>
 * A partition that is completed has none of them. For each feed, there is {@value #DEAD_LETTERS}; and {@value #STATUS_AGE} is how
 * many seconds old all of these are.
 *
 * <p>They are read on a thread of their own, every 15 seconds unless set otherwise, and less often while the database is slow or
 * fails. So a scrape never waits for the database.
 */
public final class FeedMetrics implements MeterBinder, AutoCloseable {

    public static final String LAG = "tidemark.feed.lag";
    public static final String FAILING = "tidemark.feed.failing";
    public static final String FAILURES = "tidemark.feed.failures";
    public static final String PAUSED = "tidemark.feed.paused";
    public static final String CURSOR_AGE = "tidemark.feed.cursor.age";
    public static final String DEAD_LETTERS = "tidemark.feed.dead.letters";
    public static final String STATUS_AGE = "tidemark.feed.status.age";

    private static final Logger log = LoggerFactory.getLogger(FeedMetrics.class);
    private static final Duration QUERY_TIMEOUT = Duration.ofSeconds(5);
    private static final Duration UNTIL_STARTED = Duration.ofMillis(250);
    private static final Duration LONGEST_PAUSE = Duration.ofMinutes(5);

    private record Key(String feed, String partition) {}

    /** What was read, and when: by the clock of the database, and of this JVM. */
    private record Snapshot(Map<Key, PartitionStatus> partitions, Map<String, Long> deadLetters, Instant at, long nanos) {}

    /** The gauges in one registry. {@link MultiGauge} takes those away whose partition is gone. */
    private record Gauges(
        MultiGauge lag, MultiGauge failing, MultiGauge failures, MultiGauge paused, MultiGauge cursorAge, MultiGauge deadLetters
    ) {}

    private final Feeds feeds;
    private final Duration interval;
    private final List<Gauges> bound = new ArrayList<>();
    private volatile @Nullable Snapshot latest;
    private @Nullable Thread reader;
    private volatile boolean closed;

    public FeedMetrics(Feeds feeds) {
        this(feeds, Duration.ofSeconds(15));
    }

    /** @param interval how long to wait before the feeds are asked again */
    public FeedMetrics(Feeds feeds, Duration interval) {
        this.feeds = Objects.requireNonNull(feeds, "feeds");
        this.interval = interval;
        if (!interval.isPositive()) {
            throw new IllegalArgumentException("interval must be > 0, not " + interval);
        }
    }

    /** Adds the gauges to the registry, once the feeds have started. */
    @Override
    public synchronized void bindTo(MeterRegistry registry) {
        if (closed) {
            throw new IllegalStateException("These metrics are closed");
        }
        Gauges gauges = new Gauges(
            gauge(registry, LAG, "Entries that are not read yet", null),
            gauge(registry, FAILING, "1 while the polls of the partition fail", null),
            gauge(registry, FAILURES, "Polls of the partition that have failed in a row", null),
            gauge(registry, PAUSED, "1 while the partition or its feed is paused", null),
            gauge(registry, CURSOR_AGE, "Time since the partition moved", "seconds"),
            gauge(registry, DEAD_LETTERS, "Entries that were passed by, and can be looked at and retried", null));
        Gauge.builder(STATUS_AGE, this, FeedMetrics::statusAge).description("Time since the gauges of the feeds were read")
            .baseUnit("seconds").strongReference(true).register(registry);
        bound.add(gauges);
        Snapshot snapshot = latest;
        if (snapshot != null) {
            show(gauges, snapshot);
        }
        if (reader == null) {
            reader = Thread.ofVirtual().name("tidemark-metrics").start(this::keepReading);
        }
    }

    private static MultiGauge gauge(MeterRegistry registry, String name, String description, @Nullable String unit) {
        return MultiGauge.builder(name).description(description).baseUnit(unit).register(registry);
    }

    private void keepReading() {
        int failed = 0;
        while (!closed) {
            Duration pause = UNTIL_STARTED;
            if (feeds.isRunning()) {
                long start = System.nanoTime();
                try {
                    refresh();
                    failed = 0;
                } catch (RuntimeException e) {
                    if (closed || !feeds.isRunning()) {
                        continue;
                    }
                    failed = Math.min(failed + 1, 10);
                    log.warn("Reading the status of the feeds for metrics failed: {}", e.toString());
                }
                // Asks for at most a fifth of the time, however slow the database is
                pause = longer(interval, Duration.ofNanos(4 * (System.nanoTime() - start))).multipliedBy(1L << failed);
                pause = pause.compareTo(LONGEST_PAUSE) > 0 ? longer(interval, LONGEST_PAUSE) : pause;
            }
            try {
                Thread.sleep(pause);
            } catch (InterruptedException e) {
                return; // closed
            }
        }
    }

    private static Duration longer(Duration a, Duration b) {
        return a.compareTo(b) >= 0 ? a : b;
    }

    /** Reads the status of the feeds now, rather than when it is due. The feeds must have started. */
    public void refresh() {
        FeedAdmin admin = feeds.admin().withQueryTimeout(QUERY_TIMEOUT);
        long nanos = System.nanoTime();
        Instant at = admin.databaseNow();
        Map<Key, PartitionStatus> partitions = new HashMap<>();
        Map<String, Long> deadLetters = new HashMap<>();
        for (FeedStatus feed : admin.statuses()) {
            deadLetters.put(feed.feed(), feed.deadLetters());
            feed.partitions().stream().filter(partition -> !partition.completed())
                .forEach(partition -> partitions.put(new Key(feed.feed(), partition.partition()), partition));
        }
        Snapshot snapshot = new Snapshot(partitions, deadLetters, at, nanos);
        synchronized (this) {
            if (closed || Thread.currentThread().isInterrupted()) {
                return;
            }
            latest = snapshot;
            bound.forEach(gauges -> show(gauges, snapshot));
        }
    }

    private void show(Gauges gauges, Snapshot snapshot) {
        show(gauges.lag, snapshot, FeedMetrics::lag);
        show(gauges.failing, snapshot, partition -> partition.failing() ? 1 : 0);
        show(gauges.failures, snapshot, PartitionStatus::failures);
        show(gauges.paused, snapshot, partition -> partition.paused() ? 1 : 0);
        show(gauges.cursorAge, snapshot, this::cursorAge);
        gauges.deadLetters.register(snapshot.deadLetters.keySet().stream().<MultiGauge.Row<?>>map(feed ->
            MultiGauge.Row.of(Tags.of("feed", feed), this, metrics -> metrics.deadLetters(feed))).toList());
    }

    /** Gauges for the partitions that have a value. Those there already stay, and read the newest snapshot. */
    private void show(MultiGauge gauge, Snapshot snapshot, ToDoubleFunction<PartitionStatus> value) {
        gauge.register(snapshot.partitions.entrySet().stream().filter(entry -> !Double.isNaN(value.applyAsDouble(entry.getValue())))
            .<MultiGauge.Row<?>>map(entry -> {
                Key key = entry.getKey();
                return MultiGauge.Row.of(Tags.of("feed", key.feed, "partition", key.partition), this, metrics -> metrics.read(key, value));
            }).toList());
    }

    private double read(Key key, ToDoubleFunction<PartitionStatus> value) {
        Snapshot snapshot = latest;
        PartitionStatus partition = snapshot != null ? snapshot.partitions.get(key) : null;
        return partition != null ? value.applyAsDouble(partition) : Double.NaN;
    }

    private double deadLetters(String feed) {
        Snapshot snapshot = latest;
        Long count = snapshot != null ? snapshot.deadLetters.get(feed) : null;
        return count != null ? count : Double.NaN;
    }

    private static double lag(PartitionStatus partition) {
        Long lag = partition.lag();
        return lag != null ? lag : Double.NaN;
    }

    private double cursorAge(PartitionStatus partition) {
        Snapshot snapshot = latest;
        Instant moved = partition.lastMovedAt();
        return snapshot == null || moved == null ? Double.NaN : Math.max(0, Duration.between(moved, snapshot.at).toMillis()) / 1_000.0;
    }

    private double statusAge() {
        Snapshot snapshot = latest;
        return snapshot != null ? (System.nanoTime() - snapshot.nanos) / 1e9 : Double.NaN;
    }

    /** Stops asking the database. The gauges keep the last they had. */
    @Override
    public synchronized void close() {
        closed = true;
        if (reader != null) {
            reader.interrupt();
        }
    }
}
