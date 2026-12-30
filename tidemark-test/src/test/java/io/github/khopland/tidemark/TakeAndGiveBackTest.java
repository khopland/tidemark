package io.github.khopland.tidemark;

import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import javax.sql.DataSource;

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

    @Test
    void aPageThatGivesThePartitionBackKeepsAnEarlierPoll() throws Exception {
        FeedStore store = new FeedStore(new Db(tester.dataSource(), "tidemark", () -> Duration.ZERO));
        execute("INSERT INTO tidemark.feed (feed_name, partition_name) VALUES ('f', ''), ('f', 'p1'), ('f', 'p2')");
        Map<String, FeedStore.Claimed> taken = new HashMap<>();
        store.claim(Map.of("f", 2), LEASE).taken().forEach(claimed -> taken.put(claimed.row().partition(), claimed));
        execute("UPDATE tidemark.feed SET next_poll_at = now() WHERE partition_name = 'p2'");
        FeedStep<String> step = new FeedStep<>(List.of("e"), "1", null, null, false, false, false, false, false, false);

        FeedStore.Moved normal = store.advance(null, taken.get("p1").row(), taken.get("p1").lease(),
            step, 1, 0, true, false, Duration.ofHours(1));
        FeedStore.Moved woken = store.advance(null, taken.get("p2").row(), taken.get("p2").lease(),
            step, 1, 0, true, false, Duration.ofHours(1));

        assertThat(normal).isNotNull();
        assertThat(normal.due()).isBetween(Duration.ofMinutes(59), Duration.ofHours(1));
        assertThat(woken).isNotNull();
        assertThat(woken.due()).as("concurrent wake-up stays").isLessThanOrEqualTo(Duration.ZERO);
        assertThat(count("lease_id IS NULL AND leased_until IS NULL AND partition_name IN ('p1', 'p2')")).isEqualTo(2);
    }

    /** The statement runs in the handler's transaction, and may do so long after that began. */
    @Test
    void aPollAskedForDuringTheTransactionOfAPageIsDueOnceThatCommits() throws Exception {
        FeedStore store = new FeedStore(new Db(tester.dataSource(), "tidemark", () -> Duration.ZERO));
        execute("INSERT INTO tidemark.feed (feed_name, partition_name) VALUES ('f', ''), ('f', 'woken'), ('f', 'slow')");
        Map<String, FeedStore.Claimed> taken = new HashMap<>();
        store.claim(Map.of("f", 2), LEASE).taken().forEach(claimed -> taken.put(claimed.row().partition(), claimed));
        FeedStep<String> step = new FeedStep<>(List.of("e"), "1", null, null, false, false, false, false, false, false);

        try (Connection page = tester.dataSource().getConnection(); Statement statement = page.createStatement()) {
            page.setAutoCommit(false);
            statement.execute("SELECT now()");
            store.wake(List.of("f"), "woken");
            for (String partition : List.of("woken", "slow")) {
                FeedStore.Claimed claimed = taken.get(partition);
                FeedStore.Moved moved = store.advance(page, claimed.row(), claimed.lease(), step, 1, 0, true, true, Duration.ofHours(1));
                assertThat(moved).isNotNull();
                if (partition.equals("woken")) {
                    assertThat(moved.due()).isLessThanOrEqualTo(Duration.ZERO);
                }
            }
            page.commit();
        }

        assertThat(count("partition_name = 'slow' AND next_poll_at > last_polled_at + interval '1 hour'"))
            .as("the poll interval counts from the end of the page").isEqualTo(1);
    }

    /** The first waits far longer than the test may take, so only the second can have given it back. */
    @Test
    void aTurnThatWaitsForOthersIsGivenBackByTheNextToEnd() throws Exception {
        AtomicInteger connections = new AtomicInteger();
        FeedStore store = new FeedStore(new Db(counting(connections), "tidemark", () -> Duration.ZERO));
        execute("INSERT INTO tidemark.feed (feed_name, partition_name) VALUES ('f', ''), ('f', 'p1'), ('f', 'p2')");
        List<FeedStore.Ended> turns = store.claim(Map.of("f", 2), LEASE).taken().stream()
            .map(taken -> new FeedStore.Ended(taken.row(), taken.lease(), new TurnEnd.Release(Duration.ofHours(1), true))).toList();
        GiveBacks giveBacks = new GiveBacks(store);
        connections.set(0);

        AtomicReference<Duration> due = new AtomicReference<>();
        Thread first = Thread.ofVirtual().start(() -> due.set(giveBacks.giveBack(turns.get(0), Duration.ofHours(1))));
        while (first.isAlive() && first.getState() != Thread.State.TIMED_WAITING) {
            Thread.onSpinWait();
        }
        assertThat(giveBacks.giveBack(turns.get(1), Duration.ZERO)).isEqualTo(Duration.ofHours(1));
        first.join();

        assertThat(due.get()).isEqualTo(Duration.ofHours(1));
        assertThat(connections.get()).isEqualTo(1);
        assertThat(count("lease_id IS NULL AND partition_name <> ''")).isEqualTo(2);
    }

    @Test
    void theKeeperAsksOnceForAllFeedsUnlessSomethingIsNew() throws Exception {
        AtomicInteger connections = new AtomicInteger();
        List<Feed<?>> feeds = List.of("f1", "f2", "f3", "f4", "f5").stream()
            .<Feed<?>>map(name -> new Feed<>(name, FeedSpec.named(name).from(MemoryFeed.of()).forEach((_, _) -> {}),
                FeedOptions.builder().build(), false))
            .toList();
        FeedStore store = new FeedStore(new Db(counting(connections), "tidemark", () -> Duration.ZERO));
        store.create(feeds.stream().map(f -> FeedStore.Start.feed(f.name(), false)).toList());
        FeedKeeper keeper = new FeedKeeper(feeds, Duration.ofMinutes(1), () -> false, store, List.of(), null);
        keeper.createAll();

        connections.set(0);
        keeper.createAll();
        assertThat(connections.get()).isEqualTo(1);

        execute("UPDATE tidemark.feed SET next_poll_at = 'infinity' WHERE feed_name = 'f3' AND partition_name = '0'");
        connections.set(0);
        keeper.createAll();
        assertThat(connections.get()).as("to read them, and to have the one read again that is back").isEqualTo(2);
        assertThat(count("feed_name = 'f3' AND partition_name = '0' AND next_poll_at = 'infinity'")).isZero();
    }

    @Test
    void aPartitionIsReadLessOftenTheLongerItIsQuiet() throws Exception {
        MemoryFeed<String> source = MemoryFeed.of();
        Feeds node = tester.node(builder -> builder.spec(FeedSpec.named("quiet").from(source)
            .options(o -> o.pollInterval(Duration.ofSeconds(5)).maxPollInterval(Duration.ofMinutes(1))).forEach((_, _) -> {})));
        source.append("first");
        tester.read(node);
        assertThat(secondsToNextPoll()).as("just had an entry").isEqualTo(5);

        tester.advanceClock(Duration.ofSeconds(200)).read(node);
        assertThat(secondsToNextPoll()).as("a tenth of the time it was quiet").isBetween(20, 21);
        tester.advanceClock(Duration.ofHours(1)).read(node);
        assertThat(secondsToNextPoll()).as("at most").isEqualTo(60);

        source.append("second");
        node.pollNow();
        tester.read(node);
        assertThat(count("items_ingested = 2")).isEqualTo(1);
        assertThat(secondsToNextPoll()).as("as often as before").isEqualTo(5);
    }

    /** The first feed always has something due soon, so the node hardly ever waits as long as it may. */
    @Test
    void aNodeWithManyFeedsNoticesWhatAnotherNodeAsksFor() throws Exception {
        MemoryFeed<String> source = MemoryFeed.of();
        BlockingQueue<String> handled = new LinkedBlockingQueue<>();
        List<FeedSpec<String>> specs = new ArrayList<>();
        specs.add(FeedSpec.named("busy").from(MemoryFeed.<String>of()).pollInterval(Duration.ofMillis(20)).forEach((_, _) -> {}));
        for (int i = 0; i < 60; i++) {
            specs.add(FeedSpec.named("feed" + i).from(source).pollInterval(Duration.ofHours(1)).forEach((entry, ctx) ->
                handled.add(ctx.feed() + " " + entry.value())));
        }
        Feeds other = tester.node(builder -> builder.specs(specs)); // first, as a node that starts has every feed read
        tester.node(builder -> builder.specs(specs).readInBackground(true));
        while (count("next_poll_at > now() + interval '30 minutes'") < 60) {
            Thread.sleep(5);
        }

        source.append("entry");
        other.feed("feed42").pollNow();

        assertThat(handled.poll(SOON_SECONDS, TimeUnit.SECONDS)).isEqualTo("feed42 entry");
    }

    private int secondsToNextPoll() throws SQLException {
        try (Connection conn = tester.dataSource().getConnection(); Statement statement = conn.createStatement();
             ResultSet rs = statement.executeQuery("SELECT round(extract(epoch FROM next_poll_at - last_polled_at)) FROM tidemark.feed"
                 + " WHERE partition_name <> ''")) {
            rs.next();
            return rs.getInt(1);
        }
    }

    /** A node that listens already, and so doesn't look by itself for long. */
    private Feeds listening(FeedSpec<?> spec) throws Exception {
        Feeds node = tester.node(builder -> builder.spec(spec).readInBackground(true).wakeMode(WakeMode.AUTO_LISTEN));
        while (count("pg_stat_activity", "query LIKE 'LISTEN%' AND state = 'idle' AND datname = current_database()") == 0) {
            Thread.sleep(5);
        }
        return node;
    }

    /** Every statement of a store takes a connection. */
    private DataSource counting(AtomicInteger connections) {
        return (DataSource) Proxy.newProxyInstance(DataSource.class.getClassLoader(), new Class<?>[] {DataSource.class}, (_, method, args) -> {
            if (method.getName().equals("getConnection")) {
                connections.incrementAndGet();
            }
            return method.invoke(tester.dataSource(), args);
        });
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
