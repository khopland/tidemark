package io.github.khopland.tidemark;

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;

import io.github.khopland.tidemark.test.FeedTester;
import io.github.khopland.tidemark.test.MemoryFeed;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.extension.RegisterExtension;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * When a node takes partitions again, and that they are given back together without harm to each other. A node that listens
 * takes again after 30 seconds if nothing tells it to, so what comes sooner was not left to that.
 */
@Timeout(60)
final class TakeAndGiveBackTest {

    private static final Duration LEASE = Duration.ofMinutes(5);
    private static final int SOON_SECONDS = 10;

    @RegisterExtension
    final FeedTester tester = FeedTester.of();

    @Test
    void aPollAskedForWhileAPartitionIsReadComesOnceThatEnds() throws Exception {
        MemoryFeed<String> source = MemoryFeed.of();
        BlockingQueue<String> handled = new LinkedBlockingQueue<>();
        CountDownLatch goOn = new CountDownLatch(1);
        Feeds node = listening(FeedSpec.named("slow").from(source).pollInterval(Duration.ofHours(1)).forEach((entry, _) -> {
            handled.add(entry.value());
            goOn.await();
        }));
        Feeds other = tester.node(builder -> builder.spec(FeedSpec.named("slow").from(source).forEach((_, _) -> {})));
        source.append("first");
        node.pollNow();
        assertThat(handled.poll(SOON_SECONDS, TimeUnit.SECONDS)).isEqualTo("first");

        source.append("second");
        other.pollNow(); // which doesn't notify
        goOn.countDown();

        assertThat(handled.poll(SOON_SECONDS, TimeUnit.SECONDS)).isEqualTo("second");
    }

    @Test
    void whatWaitsForRoomIsTakenWhenATurnEnds() throws Exception {
        List<String> partitions = List.of("p0", "p1", "p2", "p3", "p4", "p5");
        MemoryFeed<String> source = MemoryFeed.partitioned(partitions.toArray(String[]::new));
        CountDownLatch handled = new CountDownLatch(partitions.size());
        Feeds node = listening(FeedSpec.named("narrow").from(source).pollInterval(Duration.ofHours(1)).concurrency(1)
            .forEach((_, _) -> handled.countDown()));
        partitions.forEach(partition -> source.appendTo(partition, List.of("entry")));
        node.pollNow();

        assertThat(handled.await(SOON_SECONDS, TimeUnit.SECONDS)).isTrue();
    }

    @Test
    void whatIsLockedOrLostDoesNotHoldBackTheOthers() throws Exception {
        FeedStore store = new FeedStore(new Db(tester.dataSource(), "tidemark", () -> Duration.ZERO));
        execute("INSERT INTO tidemark.feed (feed_name, partition_name) SELECT 'f', p FROM unnest(ARRAY['', 'free', 'locked', 'lost', 'woken']) p");
        Map<String, FeedStore.Claimed> taken = new HashMap<>();
        store.claim(Map.of("f", 4), LEASE).taken().forEach(claimed -> taken.put(claimed.row().partition(), claimed));
        execute("UPDATE tidemark.feed SET lease_id = gen_random_uuid() WHERE partition_name = 'lost'");
        execute("UPDATE tidemark.feed SET next_poll_at = now() WHERE partition_name = 'woken'");
        TurnEnd.Release end = new TurnEnd.Release(Duration.ofHours(1), true);

        Map<UUID, Duration> due;
        try (Connection conn = tester.dataSource().getConnection(); Statement statement = conn.createStatement()) {
            conn.setAutoCommit(false);
            statement.execute("SELECT id FROM tidemark.feed WHERE partition_name = 'locked' FOR UPDATE");
            due = store.withQueryTimeout(Duration.ofSeconds(5))
                .endAll(taken.values().stream().map(one -> new FeedStore.Ended(one.row(), one.lease(), end)).toList());
            conn.rollback();
        }

        assertThat(due).containsOnlyKeys(taken.get("free").lease(), taken.get("woken").lease());
        assertThat(due.get(taken.get("free").lease())).isEqualTo(Duration.ofHours(1));
        assertThat(due.get(taken.get("woken").lease())).as("the sooner one stays").isLessThanOrEqualTo(Duration.ZERO);
        assertThat(count("lease_id IS NULL AND leased_until IS NULL AND partition_name IN ('free', 'woken')")).isEqualTo(2);
        assertThat(count("lease_id IS NOT NULL AND leased_until IS NOT NULL AND partition_name IN ('locked', 'lost')")).isEqualTo(2);
    }

    /** A node that listens already, and so doesn't look by itself for long. */
    private Feeds listening(FeedSpec<?> spec) throws Exception {
        Feeds node = tester.node(builder -> builder.spec(spec).readInBackground(true).wakeMode(WakeMode.AUTO_LISTEN));
        while (count("pg_stat_activity", "query LIKE 'LISTEN%' AND state = 'idle' AND datname = current_database()") == 0) {
            Thread.sleep(5);
        }
        return node;
    }

    private void execute(String sql) throws SQLException {
        try (Connection conn = tester.dataSource().getConnection(); Statement statement = conn.createStatement()) {
            statement.execute(sql);
        }
    }

    private int count(String where) throws SQLException {
        return count("tidemark.feed", where);
    }

    private int count(String table, String where) throws SQLException {
        try (Connection conn = tester.dataSource().getConnection(); Statement statement = conn.createStatement();
             ResultSet rs = statement.executeQuery("SELECT count(*) FROM " + table + " WHERE " + where)) {
            rs.next();
            return rs.getInt(1);
        }
    }
}
