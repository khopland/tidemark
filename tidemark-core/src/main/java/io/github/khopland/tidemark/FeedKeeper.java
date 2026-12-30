package io.github.khopland.tidemark;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.stream.Collectors;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** Creates the rows of new partitions, at the start and then now and then, and deletes what is old. */
final class FeedKeeper {

    private static final int KEY_BATCHES = 20;
    /** How long a start waits for the sources to answer. Those that take longer are read as soon as they do. */
    private static final Duration START_WAIT = Duration.ofSeconds(30);
    private static final Logger log = LoggerFactory.getLogger(FeedKeeper.class);

    private final Collection<Feed<?>> feeds;
    private final Duration interval;
    private final BooleanSupplier running;
    private final FeedStore store;
    private final List<FeedExtension> extensions;
    private final FeedExtension.Host host;
    /** Where going through the deduplication keys of a feed stopped, unless it got through all of them. */
    private final Map<String, Stop> stops = new HashMap<>();
    private final CountDownLatch seeded = new CountDownLatch(1);
    private final Thread thread = Thread.ofVirtual().name("tidemark-keeper").unstarted(this::run);

    FeedKeeper(
        Collection<Feed<?>> feeds, Duration interval, BooleanSupplier running, FeedStore store,
        List<FeedExtension> extensions, FeedExtension.Host host
    ) {
        this.feeds = feeds;
        this.interval = interval;
        this.running = running;
        this.store = store;
        this.extensions = extensions;
        this.host = host;
    }

    /** Returns once every partition that was found has a row, unless that takes too long. */
    void start() {
        thread.start();
        try {
            if (!seeded.await(START_WAIT.toMillis(), TimeUnit.MILLISECONDS)) {
                log.warn("The sources of some feeds have not answered in {}; starting without waiting for them", START_WAIT);
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    void stop() {
        if (thread.getState() == Thread.State.NEW) {
            return;
        }
        thread.interrupt();
        try {
            thread.join(Duration.ofSeconds(5));
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private void run() {
        try {
            // Also the first time on this virtual thread, where a source that times out can interrupt any call it waits for
            attempt("start reading some partitions", this::createAll);
        } finally {
            seeded.countDown();
        }
        while (running.getAsBoolean()) {
            try {
                Thread.sleep(interval);
            } catch (InterruptedException e) {
                return; // stopped
            }
            attempt("start reading some partitions", this::createAll);
            for (FeedExtension extension : extensions) {
                attempt("run extension housekeeping", () -> extension.onKeep(host));
            }
            attempt("delete old deduplication keys, replays and dead letters", () -> {
                store.pruneReplays();
                store.pruneDeadLetters();
                feeds.forEach(this::pruneKeys);
            });
        }
    }

    private void attempt(String what, Runnable work) {
        try {
            work.run();
        } catch (Throwable t) { // a source may throw anything
            log.warn("Failed to {}; trying again in {}", what, interval, t);
        }
    }

    /** Creates what is new of every feed, and then throws the first failure. */
    void createAll() {
        Map<String, List<FeedRow>> rows = store.rows(feeds.stream().map(Feed::name).toList()).stream()
            .collect(Collectors.groupingBy(FeedRow::feed));
        eachThenThrow(feeds, feed -> create(feed, feed.partitions(), rows.getOrDefault(feed.name(), List.of())));
    }

    private static <T> void eachThenThrow(Collection<T> items, Consumer<T> action) {
        RuntimeException failure = null;
        for (T item : items) {
            try {
                action.accept(item);
            } catch (RuntimeException e) {
                if (failure == null) {
                    failure = e;
                } else {
                    failure.addSuppressed(e);
                }
            }
        }
        if (failure != null) {
            throw failure;
        }
    }

    /** Creates the partitions that are new, which are due at once, and has those read again that had gone. */
    void create(Feed<?> feed, Collection<String> partitions) {
        create(feed, partitions, store.rows(List.of(feed.name())));
    }

    /** Asks the database for nothing if {@code found}, the rows of the feed, has all that the source has. */
    private void create(Feed<?> feed, Collection<String> partitions, List<FeedRow> found) {
        Map<String, FeedRow> rows = found.stream().collect(Collectors.toMap(FeedRow::partition, Function.identity()));
        List<FeedStore.Start> starts = new ArrayList<>();
        try {
            eachThenThrow(partitions, partition -> {
                FeedRow row = rows.get(partition);
                if (row == null || (row.cursor() == null && !feed.acknowledged())) {
                    starts.add(feed.start(partition));
                }
            });
        } finally {
            store.create(starts);
            List<String> parked = partitions.stream().filter(partition -> {
                FeedRow row = rows.get(partition);
                return row != null && row.parked();
            }).toList();
            if (!parked.isEmpty()) {
                store.unpark(feed.name(), parked);
            }
        }
    }

    /** Goes through some more of a feed's keys, from where the last time stopped, so that every partition gets its turn. */
    private void pruneKeys(Feed<?> feed) {
        if (!feed.deduplicates() || feed.options().dedupScope() != DedupScope.PERSISTENT) {
            return;
        }
        List<FeedRow> partitions = new ArrayList<>(store.rows(List.of(feed.name())));
        partitions.removeIf(row -> !row.isPartition());
        Stop stop = stops.getOrDefault(feed.name(), Stop.NOWHERE);
        int first = partitions.stream().map(FeedRow::id).toList().indexOf(stop.partition());
        String after = first < 0 ? "" : stop.key();
        Collections.rotate(partitions, -Math.max(0, first));
        int batches = 0;
        for (FeedRow partition : partitions) {
            while (after != null) {
                if (batches++ == KEY_BATCHES || !running.getAsBoolean()) {
                    stops.put(feed.name(), new Stop(partition.id(), after));
                    return;
                }
                after = store.pruneKeys(partition, after, feed.options().dedupRetention());
            }
            after = "";
        }
        stops.remove(feed.name());
    }

    /** The row id of a partition, and the last key of it that has been looked at. */
    private record Stop(long partition, String key) {
        static final Stop NOWHERE = new Stop(-1, "");
    }
}
