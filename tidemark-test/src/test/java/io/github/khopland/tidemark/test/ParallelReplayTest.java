package io.github.khopland.tidemark.test;

import java.sql.Connection;
import java.sql.Statement;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.IntStream;

import io.github.khopland.tidemark.FeedEvent;
import io.github.khopland.tidemark.FeedSpec;
import io.github.khopland.tidemark.Position;
import io.github.khopland.tidemark.ReplayStatus;
import io.github.khopland.tidemark.publish.FeedPublication;
import io.github.khopland.tidemark.publish.PublishedFeed;
import io.github.khopland.tidemark.publish.PublishedFeeds;
import io.github.khopland.tidemark.source.CursorCodec;
import io.github.khopland.tidemark.source.PartitionedSource;
import io.github.khopland.tidemark.source.Splittable;
import io.github.khopland.tidemark.sql.JdbcFeedSource;
import io.github.khopland.tidemark.sql.JdbcRow;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Verifies {@link Splittable} range splitting and {@link io.github.khopland.tidemark.FeedClient#replayParallel}.
 */
final class ParallelReplayTest {

    interface OrderEvents extends PublishedFeed<String> {}

    @RegisterExtension
    final FeedTester tester = FeedTester.of();

    @Test
    void splitLongDividesRangesContiguouslyWithoutGapsOrOverlap() {
        assertThat(Splittable.splitLong(0, 10, 3)).containsExactly(
            new Splittable.Range<>(0L, 4L),
            new Splittable.Range<>(4L, 7L),
            new Splittable.Range<>(7L, 10L)
        );
        assertThat(Splittable.splitLong(5, 8, 10)).containsExactly(
            new Splittable.Range<>(5L, 6L),
            new Splittable.Range<>(6L, 7L),
            new Splittable.Range<>(7L, 8L)
        );
        assertThat(Splittable.splitLong(4, 4, 4)).containsExactly(new Splittable.Range<>(4L, 4L));
        assertThatThrownBy(() -> Splittable.splitLong(0, 10, 0)).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void jdbcFeedSourceParallelReplayRunsChunksConcurrentlyWithExactCoverage() throws Exception {
        try (Connection conn = tester.dataSource().getConnection(); Statement st = conn.createStatement()) {
            st.execute("CREATE TABLE replay_rows (id bigint PRIMARY KEY, payload text NOT NULL)");
            for (int i = 1; i <= 40; i++) {
                st.execute("INSERT INTO replay_rows (id, payload) VALUES (" + i + ", 'row-" + i + "')");
            }
        }

        JdbcFeedSource<String> source = JdbcFeedSource.table(
            tester.dataSource(), "replay_rows", "id", rs -> rs.getString("payload")).commitOrdered();
        List<Long> replayedIds = new CopyOnWriteArrayList<>();
        CountDownLatch twoConcurrent = new CountDownLatch(2);
        AtomicInteger maxConcurrent = new AtomicInteger();
        AtomicInteger active = new AtomicInteger();

        FeedSpec<JdbcRow<String>> spec = FeedSpec.named("jdbc-parallel")
            .from(source)
            .concurrency(4)
            .pageSize(5)
            .forEach((entry, ctx) -> {
                if (ctx.replayId() != null) {
                    int now = active.incrementAndGet();
                    maxConcurrent.accumulateAndGet(now, Math::max);
                    twoConcurrent.countDown();
                    twoConcurrent.await(2, TimeUnit.SECONDS);
                    try {
                        ctx.afterCommit(() -> replayedIds.add(entry.value().cursor()));
                    } finally {
                        active.decrementAndGet();
                    }
                }
            });

        try (var feeds = tester.node(b -> b.spec(spec))) {
            // Live pass reads all 40 rows
            tester.read(feeds);
            assertThat(feeds.feed("jdbc-parallel").status().partitions().getFirst().cursor()).isEqualTo("40");

            // Parallel replay splits (0, 40] into 4 chunks and runs concurrently
            List<String> chunkIds = feeds.feed("jdbc-parallel").replayParallel(Position.BEGINNING, Position.LATEST, 4);
            assertThat(chunkIds).hasSize(4);

            tester.read(feeds);

            assertThat(maxConcurrent.get()).isGreaterThanOrEqualTo(2);
            List<Long> expected = IntStream.rangeClosed(1, 40).mapToLong(i -> i).boxed().toList();
            assertThat(replayedIds).containsExactlyInAnyOrderElementsOf(expected);
            assertThat(feeds.feed("jdbc-parallel").replays()).hasSize(4)
                .allSatisfy(r -> assertThat(r.state()).isEqualTo(ReplayStatus.State.COMPLETED));
            assertThat(feeds.feed("jdbc-parallel").status().partitions().getFirst().cursor()).isEqualTo("40");
        }
    }

    @Test
    void publishedTopicParallelReplayAndCapabilityPropagation() throws Exception {
        List<Long> replayed = new CopyOnWriteArrayList<>();
        PublishedFeeds published = PublishedFeeds.builder(tester.dataSource())
            .publish(FeedPublication.of(OrderEvents.class))
            .build();
        FeedSpec<FeedEvent<String>> consumer = published.fromPublished("orders-consumer", OrderEvents.class)
            .concurrency(3)
            .forEach((entry, ctx) -> {
                if (ctx.replayId() != null) {
                    ctx.afterCommit(() -> replayed.add(entry.value().position()));
                }
            });

        try (var feeds = tester.node(b -> b
                .spec(consumer)
                .extension(published))) {
            OrderEvents pub = published.publisher(OrderEvents.class);
            for (int i = 1; i <= 15; i++) {
                pub.append("k" + i, "order-" + i);
            }
            tester.read(feeds);

            List<String> chunks = feeds.feed("orders-consumer").replayParallel(Position.BEGINNING, Position.LATEST, 3);
            assertThat(chunks).hasSize(3);
            tester.read(feeds);

            List<Long> expected = IntStream.rangeClosed(1, 15).mapToLong(i -> i).boxed().toList();
            assertThat(replayed).containsExactlyInAnyOrderElementsOf(expected);
        }

        // Verify map() and PartitionedSource preserve Splittable
        JdbcFeedSource<String> jdbc = JdbcFeedSource.table(
            tester.dataSource(), "tidemark.feed", "id", rs -> rs.getString("feed_name"));
        assertThat(jdbc.map(JdbcRow::value, _ -> 0L).supports(Splittable.class)).isTrue();
        assertThat(jdbc.map(JdbcRow::value).supports(Splittable.class)).isFalse();

        PartitionedSource<JdbcRow<String>, Long> partitioned = PartitionedSource.of(
            () -> Set.of("a"), CursorCodec.number(), _ -> jdbc);
        partitioned.partitions();
        assertThat(partitioned.supports(Splittable.class)).isTrue();
    }
}
