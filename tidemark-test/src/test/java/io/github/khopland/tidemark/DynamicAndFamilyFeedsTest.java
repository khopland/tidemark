package io.github.khopland.tidemark;

import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;

import io.github.khopland.tidemark.source.CursorCodec;
import io.github.khopland.tidemark.source.CursorSource;
import io.github.khopland.tidemark.source.FeedSource;
import io.github.khopland.tidemark.source.Page;
import io.github.khopland.tidemark.source.PartitionedSource;
import io.github.khopland.tidemark.test.FeedTester;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

final class DynamicAndFamilyFeedsTest {

    private final List<String> reconcileProcessed = new CopyOnWriteArrayList<>();
    private final List<String> resetEvents = new CopyOnWriteArrayList<>();
    private final InMemorySource reconcileSource = new InMemorySource();
    private final PartitionedSource<String, Long> reconcilePartitioned = PartitionedSource.of(
        () -> Set.of("2026"), CursorCodec.number(),
        _ -> reconcileSource
    );

    private final List<String> supplierProcessed = new CopyOnWriteArrayList<>();
    private final Set<String> supplierActiveKeys = new LinkedHashSet<>(List.of("alpha"));
    private final Map<String, InMemorySource> supplierSources = new ConcurrentHashMap<>();
    private final PartitionedSource<String, Long> supplierPartitioned = PartitionedSource.of(
        () -> Set.copyOf(supplierActiveKeys), CursorCodec.number(),
        k -> supplierSources.computeIfAbsent(k, _k -> new InMemorySource())
    );

    @RegisterExtension
    final FeedTester tester = FeedTester.of(
        new ReconcileFeed(reconcilePartitioned, resetEvents::add),
        new SupplierFeed(supplierPartitioned));

    private void pollFeed(String feedName) {
        tester.read(feedName);
    }

    @Test
    void resetRunsOnResetAndReadsAgain() {
        reconcileSource.append("id-1", "id-2");

        FeedClient<String> client = tester.feeds().of(ReconcileFeed.class);
        pollFeed(client.name());
        assertThat(client.status().partitions()).hasSize(1);
        assertThat(client.status().partitions().getFirst().cursor()).isEqualTo("2");

        client.reset();

        assertThat(resetEvents).containsExactly("2026");
        assertThat(client.status().partitions().getFirst().cursor()).isEqualTo("0");

        pollFeed(client.name());

        assertThat(reconcileProcessed).containsExactly("2026:id-1", "2026:id-2", "2026:id-1", "2026:id-2");
        assertThat(client.status().partitions().getFirst().cursor()).isEqualTo("2");
    }

    @Test
    void partitionsComeAndGoAndFeedClientControls() {
        supplierSources.computeIfAbsent("alpha", _k -> new InMemorySource()).append("a1");
        supplierSources.computeIfAbsent("beta", _k -> new InMemorySource()).append("b1");

        assertThat(supplierSources.get("alpha").openCount.get()).isEqualTo(1);
        assertThat(supplierSources.get("beta").openCount.get()).isZero();

        FeedClient<String> client = tester.feeds().of(SupplierFeed.class);
        pollFeed(client.name());
        assertThat(supplierProcessed).containsExactly("alpha:a1");

        // Add beta, remove alpha
        supplierActiveKeys.remove("alpha");
        supplierActiveKeys.add("beta");
        client.pollNow();
        assertThat(supplierSources.get("alpha").closeCount.get()).isEqualTo(1);
        assertThat(supplierSources.get("beta").openCount.get()).isEqualTo(1);
        assertThat(supplierPartitioned.isActive("alpha")).isFalse();
        assertThat(supplierPartitioned.isActive("beta")).isTrue();

        pollFeed(client.name());
        assertThat(supplierProcessed).containsExactly("alpha:a1", "beta:b1");

        // FeedClient pause/resume controls
        client.pause("maintenance", "ops");
        assertThat(client.status().paused()).isTrue();
        assertThat(client.status().pausedReason()).isEqualTo("maintenance");
        client.resume();
        assertThat(client.status().paused()).isFalse();
    }

    @Test
    void preStartRegisterAndOverrideFeedOptionsWorkAndFailFast() {
        // Already-started Feeds rejects late registration
        assertThatThrownBy(() -> tester.feeds().register(new ExtraFeed(new InMemorySource())))
            .isInstanceOf(IllegalStateException.class)
            .hasMessageContaining("after start()");

        // Pre-start register() succeeds and overrideFeedOptions() wins over configure()
        InMemorySource src = new InMemorySource();
        src.append("m1", "m2", "m3", "m4");

        try (Feeds localFeeds = Feeds.builder(tester.dataSource()).readInBackground(false)
            .defaultFeedOptions(o -> o.concurrency(2))
            .overrideFeedOptions(ConfigurableFeed.class, o -> o.pageSize(3).pollInterval(Duration.ofSeconds(7)))
                .build()) {
            localFeeds.register(new ConfigurableFeed(src));
            assertThat(localFeeds.isRegistered("configurable")).isTrue();
            Feed<?> compiled = localFeeds.feeds().getFirst();
            assertThat(compiled.name()).isEqualTo("configurable");
            assertThat(compiled.options().concurrency()).isEqualTo(2);
            assertThat(compiled.options().pageSize()).isEqualTo(3);
            assertThat(compiled.options().pollInterval()).isEqualTo(Duration.ofSeconds(7));

            localFeeds.start();
            assertThatThrownBy(() -> localFeeds.register(new ExtraFeed(new InMemorySource())))
                .isInstanceOf(IllegalStateException.class);
        }

        // Unknown feed name in overrideFeedOptions fails fast
        try (Feeds unknownOverride = Feeds.builder(tester.dataSource())
                .handler(new ConfigurableFeed(new InMemorySource()))
                .overrideFeedOptions("nonexistent-feed", o -> o.pageSize(5))
                .build()) {
            assertThatThrownBy(unknownOverride::start)
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("nonexistent-feed");
        }
    }

    // -------------------------------------------------------------------------
    // Feed handlers
    // -------------------------------------------------------------------------

    @FeedName("reconcile-feed")
    private final class ReconcileFeed implements FeedHandler<String> {
        private final PartitionedSource<String, Long> source;
        private final Consumer<String> onReset;

        ReconcileFeed(PartitionedSource<String, Long> source, Consumer<String> onReset) {
            this.source = source;
            this.onReset = onReset;
        }

        @Override
        public FeedSource source() {
            return source;
        }

        @Override
        public void configure(FeedOptions.Builder options) {
            options.pollInterval(Duration.ofSeconds(5));
        }

        @Override
        public void onEntry(String id, FeedContext ctx) {
            ctx.afterCommit(() -> reconcileProcessed.add(ctx.partition() + ":" + id));
        }

        @Override
        public void onReset(String partition) {
            onReset.accept(partition);
        }
    }

    @FeedName("supplier-feed")
    private final class SupplierFeed implements FeedHandler<String> {
        private final PartitionedSource<String, Long> source;

        SupplierFeed(PartitionedSource<String, Long> source) {
            this.source = source;
        }

        @Override
        public FeedSource source() {
            return source;
        }

        @Override
        public void configure(FeedOptions.Builder options) {
            options.pollInterval(Duration.ofSeconds(5));
        }

        @Override
        public void onEntry(String entry, FeedContext ctx) {
            ctx.afterCommit(() -> supplierProcessed.add(ctx.partition() + ":" + entry));
        }
    }

    private final class ConfigurableFeed implements FeedHandler<String> {
        private final InMemorySource source;

        ConfigurableFeed(InMemorySource source) {
            this.source = source;
        }

        @Override
        public FeedSource source() {
            return source;
        }

        @Override
        public void configure(FeedOptions.Builder options) {
            options.pageSize(25).pollInterval(Duration.ofSeconds(30));
        }

        @Override
        public void onEntry(String entry, FeedContext ctx) {}
    }

    private final class ExtraFeed implements FeedHandler<String> {
        private final InMemorySource source;

        ExtraFeed(InMemorySource source) {
            this.source = source;
        }

        @Override
        public FeedSource source() {
            return source;
        }

        @Override
        public void onEntry(String entry, FeedContext ctx) {}
    }

    /** Minimal single-partition in-memory CursorSource for self-contained tests. */
    private static final class InMemorySource implements CursorSource<String, Long> {
        private final List<String> items = new ArrayList<>();
        final AtomicInteger openCount = new AtomicInteger();
        final AtomicInteger closeCount = new AtomicInteger();

        synchronized void append(String... entries) {
            for (String e : entries) {
                items.add(e);
            }
        }

        @Override
        public CursorCodec<Long> cursors() {
            return CursorCodec.number();
        }

        @Override
        public Long beginning(String partition) {
            return 0L;
        }

        @Override
        public synchronized Page<String, Long> read(String partition, Long cursor, int max) {
            int start = (int) Math.min(cursor, items.size());
            int end = Math.min(start + max, items.size());
            List<String> slice = List.copyOf(items.subList(start, end));
            return new Page<>(slice, (long) end, end < items.size());
        }

        @Override
        public void open() {
            openCount.incrementAndGet();
        }

        @Override
        public void close() {
            closeCount.incrementAndGet();
        }
    }
}
