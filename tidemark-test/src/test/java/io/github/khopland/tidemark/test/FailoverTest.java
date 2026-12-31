package io.github.khopland.tidemark.test;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.BooleanSupplier;
import java.util.stream.IntStream;

import io.github.khopland.tidemark.Entry;
import io.github.khopland.tidemark.FeedName;
import io.github.khopland.tidemark.FeedSpec;
import io.github.khopland.tidemark.Feeds;
import io.github.khopland.tidemark.KeyErrorPolicy;
import io.github.khopland.tidemark.PartitionStatus;
import io.github.khopland.tidemark.source.FeedSource;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import static org.assertj.core.api.Assertions.assertThat;

/** What happens to the position, and to what the handlers write, when a node fails while it reads. */
@Timeout(60)
final class FailoverTest {

    private static final Duration LEASE = Duration.ofSeconds(30);

    private final MemoryFeed<String> source = MemoryFeed.of();
    private final FeedTester tester = FeedTester.of();
    private final List<Thread> threads = new ArrayList<>();

    @BeforeEach
    void start() throws SQLException {
        tester.start();
        execute("CREATE TABLE seen (entry text NOT NULL, node text NOT NULL)");
    }

    @AfterEach
    void stop() throws InterruptedException {
        for (Thread thread : threads) {
            thread.join(Duration.ofSeconds(20));
        }
        tester.close();
    }

    @Test
    void anotherNodeGoesOnWhenOneDies() throws Exception {
        FlakyDataSource network = new FlakyDataSource(tester.database().newPool(5));
        Copy dying = new Copy("dying", source);
        Copy other = new Copy("other", source);
        Feeds first = node(network, dying, LEASE);
        Feeds second = node(other, LEASE);
        append(1, 5);
        dying.blockNext();
        Thread reading = read(first);
        dying.awaitBlocked();

        network.cut();
        tester.read(second);
        assertThat(seen()).as("the lease holds").isEmpty();
        tester.advanceClock(LEASE);
        tester.read(second);
        assertThat(seen()).containsExactly("1 other", "2 other", "3 other", "4 other", "5 other");

        network.restore();
        dying.unblock();
        first.close();
        reading.join();
        assertThat(status(second).failures()).isZero();
        assertThat(status(second).cursor()).isEqualTo("5");
    }

    @Test
    void aNodeThatFreezesPastItsLeaseCommitsNothing() throws Exception {
        Copy frozen = new Copy("frozen", source);
        Copy other = new Copy("other", source);
        Feeds first = node(frozen, LEASE);
        Feeds second = node(other, LEASE);
        append(1, 3);
        frozen.blockNext();
        Thread reading = read(first);
        frozen.awaitBlocked();

        tester.advanceClock(LEASE);
        other.blockNext();
        Thread taking = read(second);
        other.awaitBlocked(); // both have read the same page, and handle it at the same time
        frozen.unblock();
        reading.join();
        assertThat(seen()).as("the one whose lease was taken over is rolled back").isEmpty();
        assertThat(status(second).cursor()).isEqualTo("0");

        other.unblock();
        taking.join();
        assertThat(seen()).containsExactly("1 other", "2 other", "3 other");
        assertThat(status(second).failures()).isZero();
        assertThat(frozen.committed).isEmpty();
        assertThat(other.committed).containsExactly("1", "2", "3");
    }

    @Test
    void aNodeThatLosesItsLeaseIsInterrupted() throws Exception {
        Copy slow = new Copy("slow", source);
        Feeds first = node(slow, Duration.ofMillis(300));
        Feeds second = node(new Copy("other", source), LEASE);
        append(1, 1);
        slow.blockNext();
        Thread reading = read(first);
        slow.awaitBlocked();

        await(() -> { // the slow one renews every 100 ms, so taking it over may take a few tries
            tester.advanceClock(Duration.ofSeconds(10));
            tester.read(second);
            return slow.interrupted.get() && status(second).cursor().equals("1");
        });
        reading.join();
        assertThat(seen()).containsExactly("1 other");
        assertThat(status(second).failures()).isZero();
    }

    @Test
    void aSlowNodeKeepsItsLease() throws Exception {
        Duration lease = Duration.ofMillis(600);
        Copy slow = new Copy("slow", source);
        Feeds first = node(slow, lease);
        Feeds second = node(new Copy("other", source), lease);
        append(1, 2);
        slow.blockNext();
        Thread reading = read(first);
        slow.awaitBlocked();

        long end = System.nanoTime() + lease.multipliedBy(3).toNanos();
        await(() -> {
            tester.read(second);
            return System.nanoTime() - end > 0;
        });
        slow.unblock();
        reading.join();
        assertThat(seen()).containsExactly("1 slow", "2 slow");
    }

    @Test
    void aConnectionLostInAHandlerFailsThePageOnce() throws Exception {
        FlakyDataSource network = new FlakyDataSource(tester.database().newPool(5));
        Copy copy = new Copy("a", source);
        Feeds node = node(network, copy, LEASE);
        append(1, 3);
        copy.blockNext();
        Thread reading = read(node);
        copy.awaitBlocked();
        network.cut();
        network.restore();
        copy.unblock();
        reading.join();
        assertThat(seen()).isEmpty();
        assertThat(status(node).failures()).isEqualTo(1);

        tester.read(node);
        assertThat(seen()).as("it waits before it tries again").isEmpty();
        tester.advanceClock(Duration.ofSeconds(2));
        tester.read(node);
        assertThat(seen()).containsExactly("1 a", "2 a", "3 a");
        assertThat(status(node).failures()).isZero();
    }

    @Test
    void aLostAnswerToACommitDoesNotRepeatThePage() throws Exception {
        FlakyDataSource network = new FlakyDataSource(tester.database().newPool(5));
        Feeds node = node(network, new Copy("a", source), LEASE);
        append(1, 3);
        network.loseNextCommitAnswer();
        tester.read(node);
        assertThat(seen()).containsExactly("1 a", "2 a", "3 a");
        assertThat(status(node).failures()).isEqualTo(1);

        append(4, 4);
        tester.advanceClock(Duration.ofSeconds(2));
        tester.read(node);
        assertThat(seen()).containsExactly("1 a", "2 a", "3 a", "4 a");
        assertThat(status(node).failures()).isZero();
    }

    /** When nothing runs after the commit, the partition is given back in the page's own commit, and that answer can be lost too. */
    @Test
    void aLostAnswerToACommitThatGaveThePartitionBackDoesNotRepeatThePage() throws Exception {
        FlakyDataSource network = new FlakyDataSource(tester.database().newPool(5));
        Feeds node = node(network, new Copy("a", source).withoutAfterCommit(), LEASE);
        append(1, 3);
        network.loseNextCommitAnswer();
        tester.read(node);
        assertThat(seen()).containsExactly("1 a", "2 a", "3 a");
        assertThat(status(node).failures()).as("the give-back committed with the page, so nothing failed there").isZero();
        assertThat(count("tidemark.feed WHERE feed_name = 'copy' AND partition_name = '0' AND lease_id IS NULL")).isOne();

        append(4, 4);
        tester.advanceClock(Duration.ofSeconds(2));
        tester.read(node);
        assertThat(seen()).containsExactly("1 a", "2 a", "3 a", "4 a");
    }

    /** Such a page has no lease left once it has committed. Renewing finds that before the turn has its answer. */
    @Test
    void aTurnIsNotInterruptedWhileItGivesThePartitionBackWithItsPage() throws Exception {
        FlakyDataSource network = new FlakyDataSource(tester.database().newPool(5));
        Feeds node = node(network, new Copy("a", source).withoutAfterCommit(), Duration.ofSeconds(1));
        append(1, 3);
        network.delayNextCommitAnswer();
        tester.read(node);
        assertThat(network.interruptedCommit()).isFalse();
        assertThat(seen()).containsExactly("1 a", "2 a", "3 a");
        assertThat(status(node).failures()).isZero();
    }

    @Test
    void aPartitionIsGivenBackOnceTheDatabaseIsThereAgain() throws Exception {
        FlakyDataSource network = new FlakyDataSource(tester.database().newPool(5));
        Copy copy = new Copy("a", source);
        Feeds first = node(network, copy, LEASE);
        Feeds second = node(new Copy("b", source), LEASE);
        append(1, 1);
        copy.blockNext();
        Thread reading = read(first);
        copy.awaitBlocked();
        network.cut();
        copy.unblock();
        await(() -> copy.failed.get());
        network.restore();
        reading.join();

        tester.advanceClock(Duration.ofSeconds(2)); // the backoff, and much less than the lease
        tester.read(second);
        assertThat(seen()).containsExactly("1 b");
    }

    @Test
    void aNodeThatStopsGivesBackWhatItInterrupts() throws Exception {
        Copy stuck = new Copy("stuck", source);
        Feeds first = tester.node(feeds -> feeds.spec(stuck.spec()).lease(LEASE).shutdownTimeout(Duration.ZERO));
        Feeds second = node(new Copy("other", source), LEASE);
        append(1, 1);
        stuck.blockNext();
        Thread reading = read(first);
        stuck.awaitBlocked();
        first.close();
        reading.join();
        assertThat(stuck.interrupted).isTrue();

        tester.read(second);
        assertThat(seen()).containsExactly("1 other");
        assertThat(status(second).failures()).isZero();
    }

    /** Varde 0.3.0 knows nothing of leases, and only checks the version. */
    @Test
    void onlyOneOfTwoCommitsWhenTheOtherHasNoLease() throws Exception {
        Copy copy = new Copy("new", source);
        Feeds node = node(copy, LEASE);
        append(1, 3);
        copy.blockNext();
        Thread reading = read(node);
        copy.awaitBlocked();
        execute("INSERT INTO seen SELECT n::text, 'old' FROM generate_series(1, 2) n");
        execute("UPDATE tidemark.feed SET version = version + 1, cursor_value = '2' WHERE feed_name = 'copy' AND partition_name = '0'");
        copy.unblock();
        reading.join();
        assertThat(seen()).containsExactly("1 old", "2 old", "3 new");
        assertThat(status(node).failures()).isZero();
    }

    /** Several lanes commit before the position does, so each has to find out by itself. */
    @Test
    void aNodeThatFreezesPastItsLeaseCommitsNoneOfItsLanes() throws Exception {
        CountDownLatch blocked = new CountDownLatch(4);
        CountDownLatch go = new CountDownLatch(1);
        Feeds first = tester.node(feeds -> feeds.lease(LEASE).spec(keyed().commitLanes(4).forEach((entry, ctx) -> {
            ctx.update("INSERT INTO seen VALUES (?, 'frozen')", entry.value());
            blocked.countDown();
            go.await();
        })));
        Feeds second = tester.node(feeds -> feeds.lease(LEASE).spec(keyed().commitLanes(4).forEach((entry, ctx) ->
            ctx.update("INSERT INTO seen VALUES (?, 'other')", entry.value()))));
        append(1, 4);
        Thread reading = read(first);
        assertThat(blocked.await(10, TimeUnit.SECONDS)).isTrue();

        tester.advanceClock(LEASE);
        tester.read(second);
        go.countDown();
        reading.join();
        assertThat(seen()).containsExactly("1 other", "2 other", "3 other", "4 other");
        assertThat(status(second).cursor()).isEqualTo("4");
        assertThat(status(second).failures()).isZero();
    }

    @Test
    void aPauseStopsLanesThatHaveNotCommitted() throws Exception {
        CountDownLatch blocked = new CountDownLatch(2);
        CountDownLatch go = new CountDownLatch(1);
        Feeds node = tester.node(feeds -> feeds.lease(LEASE).spec(keyed().commitLanes(2).forEach((entry, ctx) -> {
            ctx.update("INSERT INTO seen VALUES (?, 'a')", entry.value());
            blocked.countDown();
            go.await();
        })));
        append(1, 2);
        Thread reading = read(node);
        assertThat(blocked.await(10, TimeUnit.SECONDS)).isTrue();
        node.feed("copy").pause("wait", "ops");
        go.countDown();
        reading.join();
        assertThat(seen()).isEmpty();

        node.feed("copy").resume();
        tester.read(node);
        assertThat(seen()).containsExactly("1 a", "2 a");
    }

    /** What docs/feeds.md warns of: the lanes that did commit are run again. */
    @Test
    void aLaneThatFailsLetsTheOthersRunAgain() throws Exception {
        assertThat(seenWhenOneOfTwoLanesFailsOnce(keyed())).containsExactly("1 a", "1 a", "2 a");
    }

    /** And what it advises: the keys commit with the lane. */
    @Test
    void aLaneThatFailsRepeatsNothingWithDeduplication() throws Exception {
        assertThat(seenWhenOneOfTwoLanesFailsOnce(keyed().dedupBy(Entry::value))).containsExactly("1 a", "2 a");
    }

    private List<String> seenWhenOneOfTwoLanesFailsOnce(FeedSpec<String> spec) throws Exception {
        AtomicBoolean fail = new AtomicBoolean(true);
        Feeds node = tester.node(feeds -> feeds.spec(spec.commitLanes(2).forEach((entry, ctx) -> {
            if (entry.value().equals("2") && fail.getAndSet(false)) {
                await(() -> rows() == 1); // the other lane has committed
                throw new IllegalStateException("fails once");
            }
            ctx.update("INSERT INTO seen VALUES (?, 'a')", entry.value());
        })));
        append(1, 2);
        tester.read(node);
        assertThat(status(node).cursor()).isEqualTo("0");
        tester.advanceClock(Duration.ofSeconds(2));
        tester.read(node);
        assertThat(status(node).cursor()).isEqualTo("2");
        return seen();
    }

    /** Parking keys doesn't need more than one lane, and one lane commits with the position. */
    @Test
    void aLostAnswerToACommitDoesNotRepeatAPageThatMayParkKeys() throws Exception {
        FlakyDataSource network = new FlakyDataSource(tester.database().newPool(5));
        Feeds node = tester.node(network, feeds -> feeds.spec(keyed().onKeyError(KeyErrorPolicy.PARK_KEY).forEach((entry, ctx) ->
            ctx.update("INSERT INTO seen VALUES (?, 'a')", entry.value()))));
        append(1, 3);
        network.loseNextCommitAnswer();
        tester.read(node);
        tester.advanceClock(Duration.ofSeconds(2));
        tester.read(node);
        assertThat(seen()).containsExactly("1 a", "2 a", "3 a");
        assertThat(status(node).cursor()).isEqualTo("3");
    }

    // -------------------------------------------------------------------------

    private FeedSpec<String> keyed() {
        return FeedSpec.<String>named("copy").from(source).options(o -> o.pollInterval(Duration.ofMillis(1))).keyBy(Entry::value);
    }

    private long rows() {
        try {
            return count("seen");
        } catch (SQLException e) {
            throw new IllegalStateException(e);
        }
    }

    private Feeds node(Copy handler, Duration lease) {
        return tester.node(feeds -> feeds.spec(handler.spec()).lease(lease));
    }

    private Feeds node(FlakyDataSource network, Copy handler, Duration lease) {
        return tester.node(network, feeds -> feeds.spec(handler.spec()).lease(lease).shutdownTimeout(Duration.ofSeconds(5)));
    }

    private Thread read(Feeds node) {
        Thread thread = Thread.ofVirtual().start(() -> tester.read(node));
        threads.add(thread);
        return thread;
    }

    private void append(int from, int to) {
        source.append(IntStream.rangeClosed(from, to).mapToObj(Integer::toString).toList());
    }

    private static PartitionStatus status(Feeds node) {
        return node.feed("copy").status().partitions().getFirst();
    }

    static void await(BooleanSupplier done) throws InterruptedException {
        long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
        while (!done.getAsBoolean()) {
            assertThat(System.nanoTime() - end).as("waited 30 seconds").isNegative();
            Thread.sleep(5);
        }
    }

    private void execute(String sql) throws SQLException {
        try (Connection conn = tester.dataSource().getConnection(); Statement statement = conn.createStatement()) {
            statement.execute(sql);
        }
    }

    private long count(String rows) throws SQLException {
        try (Connection conn = tester.dataSource().getConnection(); Statement statement = conn.createStatement();
             ResultSet rs = statement.executeQuery("SELECT count(*) FROM " + rows)) {
            assertThat(rs.next()).isTrue();
            return rs.getLong(1);
        }
    }

    private List<String> seen() throws SQLException {
        List<String> seen = new ArrayList<>();
        try (Connection conn = tester.dataSource().getConnection(); Statement statement = conn.createStatement();
             ResultSet rs = statement.executeQuery("SELECT entry || ' ' || node FROM seen ORDER BY entry::int, node")) {
            while (rs.next()) {
                seen.add(rs.getString(1));
            }
        }
        return seen;
    }

    /** Copies entries to a table, and may stop halfway. */
    @FeedName("copy")
    private static final class Copy {
        private final String node;
        private final FeedSource source;
        private final AtomicBoolean interrupted = new AtomicBoolean();
        private final AtomicBoolean failed = new AtomicBoolean();
        private final List<String> committed = new ArrayList<>();
        private volatile CountDownLatch blocked = new CountDownLatch(0);
        private volatile CountDownLatch go = new CountDownLatch(0);
        private boolean afterCommit = true;

        Copy(String node, FeedSource source) {
            this.node = node;
            this.source = source;
        }

        /** Leaves nothing to run after the commit, so that the partition is given back with the page. */
        Copy withoutAfterCommit() {
            afterCommit = false;
            return this;
        }

        void blockNext() {
            blocked = new CountDownLatch(1);
            go = new CountDownLatch(1);
        }

        void awaitBlocked() throws InterruptedException {
            assertThat(blocked.await(10, TimeUnit.SECONDS)).isTrue();
        }

        void unblock() {
            go.countDown();
        }

        FeedSpec<String> spec() {
            return FeedSpec.of(Copy.class)
                .<String>fromSource(source)
                .options(o -> o.pollInterval(Duration.ofMillis(1)))
                .forEachPage((entries, ctx) -> {
                    try {
                        List<String> values = entries.stream().map(Entry::value).toList();
                        Connection conn = ctx.connection();
                        insert(conn, values.subList(0, 1));
                        blocked.countDown();
                        go.await();
                        insert(conn, values.subList(1, values.size()));
                        if (afterCommit) {
                            ctx.afterCommit(() -> committed.addAll(values));
                        }
                    } catch (InterruptedException e) {
                        interrupted.set(true);
                        throw e;
                    } catch (SQLException e) {
                        failed.set(true);
                        throw e;
                    }
                });
        }

        private void insert(Connection conn, List<String> entries) throws SQLException {
            try (PreparedStatement insert = conn.prepareStatement("INSERT INTO seen VALUES (?, ?)")) {
                for (String entry : entries) {
                    insert.setString(1, entry);
                    insert.setString(2, node);
                    insert.executeUpdate();
                }
            }
        }
    }
}
