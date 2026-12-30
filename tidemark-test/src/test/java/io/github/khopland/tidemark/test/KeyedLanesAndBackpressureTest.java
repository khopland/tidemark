package io.github.khopland.tidemark.test;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import io.github.khopland.tidemark.Backpressure;
import io.github.khopland.tidemark.Feed;
import io.github.khopland.tidemark.FeedEvent;
import io.github.khopland.tidemark.FeedSpec;
import io.github.khopland.tidemark.KeyErrorPolicy;
import io.github.khopland.tidemark.Outcome;
import io.github.khopland.tidemark.ParkedKey;
import io.github.khopland.tidemark.Priority;
import io.github.khopland.tidemark.publish.FeedPublication;
import io.github.khopland.tidemark.publish.PublishedFeed;
import io.github.khopland.tidemark.publish.PublishedFeeds;
import io.github.khopland.tidemark.source.Bounded;
import io.github.khopland.tidemark.source.CursorCodec;
import io.github.khopland.tidemark.source.CursorSource;
import io.github.khopland.tidemark.source.Page;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Verifies key-sharded parallel commit lanes, zero head-of-line blocking ({@link KeyErrorPolicy#PARK_KEY}),
 * AIMD adaptive backpressure, priority scheduling, and declarative routing/publishing.
 */
final class KeyedLanesAndBackpressureTest {

    record Item(long seq, String key, String value) {}

    interface VipEvents extends PublishedFeed<String> {}

    /** Minimal bounded cursor source so parked keys can be re-read on retry. */
    private static final class BoundedItems implements CursorSource<Item, Long>, Bounded<Item, Long> {
        private final List<Item> items = new CopyOnWriteArrayList<>();

        void append(Item... batch) {
            items.addAll(List.of(batch));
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
        public Long after(String partition, Item entry) {
            return entry.seq();
        }

        @Override
        public Page<Item, Long> read(String partition, Long cursor, int max) {
            List<Item> matching = items.stream().filter(i -> i.seq() > cursor).toList();
            List<Item> page = matching.subList(0, Math.min(max, matching.size()));
            if (page.isEmpty()) {
                return Page.empty(cursor);
            }
            return Page.of(page, page.getLast().seq(), page.size() < matching.size());
        }
    }

    @RegisterExtension
    final FeedTester tester = FeedTester.of();

    @Test
    void parallelCommitLanesRunConcurrentlyAcrossKeysWhilePreservingPerKeyOrder() throws Exception {
        BoundedItems source = new BoundedItems();
        source.append(
            new Item(1, "k1", "a1"),
            new Item(2, "k2", "b1"),
            new Item(3, "k1", "a2"),
            new Item(4, "k2", "b2"),
            new Item(5, "k3", "c1"),
            new Item(6, "k4", "d1")
        );

        Map<String, List<String>> perKeyOrder = new ConcurrentHashMap<>();
        CountDownLatch twoConcurrent = new CountDownLatch(2);
        AtomicInteger maxConcurrent = new AtomicInteger();
        AtomicInteger active = new AtomicInteger();

        FeedSpec<Item> spec = FeedSpec.named("parallel-commits")
            .from(source)
            .keyBy(e -> e.value().key())
            .commitLanes(4)
            .forEach((entry, ctx) -> {
                int now = active.incrementAndGet();
                maxConcurrent.accumulateAndGet(now, Math::max);
                twoConcurrent.countDown();
                twoConcurrent.await(2, TimeUnit.SECONDS);
                try {
                    ctx.execute("SELECT 1");
                    perKeyOrder.computeIfAbsent(entry.value().key(), _ -> new CopyOnWriteArrayList<>())
                        .add(entry.value().value());
                } finally {
                    active.decrementAndGet();
                }
            });

        try (var feeds = tester.node(b -> b.spec(spec))) {
            tester.read(feeds);
            assertThat(maxConcurrent.get()).isGreaterThanOrEqualTo(2);
            assertThat(perKeyOrder.get("k1")).containsExactly("a1", "a2");
            assertThat(perKeyOrder.get("k2")).containsExactly("b1", "b2");
            assertThat(perKeyOrder.get("k3")).containsExactly("c1");
            assertThat(perKeyOrder.get("k4")).containsExactly("d1");
            assertThat(feeds.feed("parallel-commits").status().partitions().getFirst().cursor()).isEqualTo("6");
        }
    }

    @Test
    void parkKeyIsolatesFailingKeyWithoutBlockingOthersAndDrainsInOrderOnRecovery() throws Exception {
        BoundedItems source = new BoundedItems();
        source.append(
            new Item(1, "bad", "b1"),
            new Item(2, "good1", "g1"),
            new Item(3, "bad", "b2"),
            new Item(4, "good2", "g2")
        );

        AtomicBoolean badBroken = new AtomicBoolean(true);
        List<String> processed = new CopyOnWriteArrayList<>();

        FeedSpec<Item> spec = FeedSpec.named("park-test")
            .from(source)
            .keyBy(e -> e.value().key())
            .commitLanes(2)
            .onKeyError(KeyErrorPolicy.PARK_KEY)
            .retryBackoff(Duration.ofSeconds(10), Duration.ofMinutes(1))
            .forEach((entry, ctx) -> {
                if ("bad".equals(entry.value().key()) && badBroken.get()) {
                    throw new IllegalStateException("downstream timeout for bad");
                }
                ctx.afterCommit(() -> processed.add(entry.value().key() + ":" + entry.value().value()));
            });

        try (var feeds = tester.node(b -> b.spec(spec))) {
            tester.read(feeds);

            // Good keys committed and cursor advanced past 4 despite "bad" failing!
            assertThat(processed).containsExactlyInAnyOrder("good1:g1", "good2:g2");
            assertThat(feeds.feed("park-test").status().partitions().getFirst().cursor()).isEqualTo("4");

            // Both "bad" entries (b1 and b2) are parked in FIFO order
            List<ParkedKey> parked = feeds.feed("park-test").parkedKeys(10);
            assertThat(parked).hasSize(2);
            assertThat(parked).extracting(ParkedKey::shardKey, ParkedKey::cursor)
                .containsExactly(
                    org.assertj.core.api.Assertions.tuple("bad", "1"),
                    org.assertj.core.api.Assertions.tuple("bad", "3")
                );

            // A new live entry for "bad" while parked also appends to the parked queue (preserving FIFO)
            source.append(new Item(5, "bad", "b3"), new Item(6, "good1", "g3"));
            feeds.feed("park-test").pollNow();
            tester.read(feeds);
            assertThat(processed).contains("good1:g3").doesNotContain("bad:b3");
            assertThat(feeds.feed("park-test").parkedKeys(10)).hasSize(3);

            // Now "bad" recovers and backoff elapses: all 3 parked entries drain strictly in order b1 -> b2 -> b3!
            badBroken.set(false);
            tester.advanceClock(Duration.ofSeconds(30));
            feeds.feed("park-test").pollNow();
            tester.read(feeds);

            assertThat(feeds.feed("park-test").parkedKeys(10)).isEmpty();
            List<String> badOrder = processed.stream().filter(s -> s.startsWith("bad:")).toList();
            assertThat(badOrder).containsExactly("bad:b1", "bad:b2", "bad:b3");
        }
    }

    @Test
    void aimdBackpressurePriorityRoutingAndDeclarativePublishing() throws Exception {
        MemoryFeed<String> source = MemoryFeed.<String>of().append(List.of("vip:1", "std:2", "vip:3", "ignore:4"));
        List<String> standard = new CopyOnWriteArrayList<>();
        List<String> vipDelivered = new CopyOnWriteArrayList<>();
        AtomicBoolean failOnce = new AtomicBoolean(true);

        PublishedFeeds published = PublishedFeeds.builder(tester.dataSource())
            .publish(FeedPublication.of(VipEvents.class))
            .build();
        VipEvents vipEvents = published.publisher(VipEvents.class);

        FeedSpec<String> router = FeedSpec.named("order-router")
            .from(source)
            .priority(Priority.CRITICAL)
            .pageSize(10)
            .backpressure(Backpressure.aimd(2, 20, Duration.ofSeconds(5)))
            .route(
                FeedSpec.when(e -> e.value().startsWith("vip:"), (entry, ctx) -> {
                    if (failOnce.compareAndSet(true, false)) {
                        return Outcome.retryAfter(Duration.ofSeconds(10), "transient");
                    }
                    vipEvents.on(ctx.connection()).append(entry.value(), entry.value());
                    return Outcome.ok();
                }),
                FeedSpec.when(e -> e.value().startsWith("std:"), (entry, ctx) -> {
                    ctx.afterCommit(() -> standard.add(entry.value()));
                    return Outcome.ok();
                })
            );

        FeedSpec<FeedEvent<String>> vipSink = published.fromPublished("vip-sink", VipEvents.class)
            .priority(Priority.HIGH)
            .to(events -> events.forEach(ev -> vipDelivered.add(ev.value().value())));

        try (var feeds = tester.node(b -> b
                .spec(router)
                .spec(vipSink)
                .extension(published))) {

            Feed<?> routerFeed = feeds.feeds().stream().filter(f -> f.name().equals("order-router")).findFirst().orElseThrow();
            assertThat(routerFeed.priority()).isEqualTo(Priority.CRITICAL);
            assertThat(routerFeed.effectivePageSize()).isEqualTo(10);

            // First poll hits transient RetryAfter -> AIMD halves pageSize from 10 to 5
            tester.read(feeds);
            assertThat(routerFeed.effectivePageSize()).isEqualTo(5);

            // Next poll succeeds fast -> AIMD additively increases pageSize from 5 to 6, routes & publishes atomically
            tester.advanceClock(Duration.ofSeconds(15));
            feeds.pollNow();
            tester.read(feeds);
            feeds.feed("vip-sink").pollNow();
            tester.read(feeds);

            assertThat(routerFeed.effectivePageSize()).isEqualTo(6);
            assertThat(standard).containsExactly("std:2");
            assertThat(vipDelivered).containsExactly("vip:1", "vip:3");
        }
    }
}
