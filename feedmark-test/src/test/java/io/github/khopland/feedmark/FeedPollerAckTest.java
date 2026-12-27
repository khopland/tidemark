package io.github.khopland.feedmark;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.sql.SQLException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.BiConsumer;
import javax.sql.DataSource;

import io.github.khopland.feedmark.source.AckSource;
import io.github.khopland.feedmark.source.Delivery;
import io.github.khopland.feedmark.source.FeedSource;
import io.github.khopland.feedmark.test.FeedTester;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import static org.assertj.core.api.Assertions.assertThat;

/** What a poll of an acknowledged feed commits, spends and announces when some of its deliveries fail. */
final class FeedPollerAckTest {

    private static final String LANE = "0";

    @RegisterExtension
    final FeedTester tester = FeedTester.of();

    private final FakeQueue queue = new FakeQueue();
    private final List<String> announced = new ArrayList<>();
    private BiConsumer<String, FeedContext> onEntry = (_, _) -> { };
    private FeedStore store;
    private Feed<String> feed;
    private FeedPoller poller;

    @BeforeEach
    void setUp() throws Exception {
        try (Connection conn = tester.dataSource().getConnection(); var st = conn.createStatement()) {
            st.execute("CREATE TABLE handled (entry text)");
        }
        store = new FeedStore(new Db(tester.dataSource(), "feedmark", () -> Duration.ZERO));
        store.create(List.of(FeedStore.Start.feed("acked", false), new FeedStore.Start("acked", LANE, null, null, null, false, null, null)));
        feed = new Feed<>("acked", new AckedFeed(), FeedOptions.builder().build());
        feed.partitions();
        poller = new FeedPoller(() -> true, tester.dataSource(), store, FeedObserver.NOOP, Map.of());
    }

    private static Object invoke(java.lang.reflect.Method method, Object target, Object[] args) throws Throwable {
        try {
            return method.invoke(target, args);
        } catch (InvocationTargetException e) {
            throw e.getCause();
        }
    }

    private TurnEnd poll() {
        store.wake(List.of("acked"), null);
        Duration leased = Duration.ofMinutes(1);
        FeedStore.Claimed claimed = store.claim(Map.of("acked", 1), leased).taken().getFirst();
        TurnEnd end = poller.read(feed, new Lease(claimed, System.nanoTime() + leased.toNanos(), _ -> { }), Duration.ZERO).end();
        store.end(claimed.row(), claimed.lease(), end);
        return end;
    }

    private List<String> handled() throws Exception {
        try (Connection conn = tester.dataSource().getConnection(); var st = conn.createStatement();
             var rs = st.executeQuery("SELECT entry FROM handled ORDER BY entry")) {
            List<String> entries = new ArrayList<>();
            while (rs.next()) {
                entries.add(rs.getString(1));
            }
            return entries;
        }
    }

    private int skipsLeft() throws Exception {
        try (Connection conn = tester.dataSource().getConnection(); var st = conn.createStatement();
             var rs = st.executeQuery("SELECT skip_failing FROM feedmark.feed WHERE feed_name = 'acked' AND partition_name = ''")) {
            assertThat(rs.next()).isTrue();
            return rs.getInt(1);
        }
    }

    private void handle(String entry, FeedContext ctx) {
        ctx.beforeCommit(conn -> {
            try (var ps = conn.prepareStatement("INSERT INTO handled VALUES (?)")) {
                ps.setString(1, entry);
                ps.execute();
            }
        });
        ctx.afterCommit(() -> announced.add(entry));
        if (entry.startsWith("poison")) {
            throw new IllegalStateException("boom after writing");
        }
    }

    @Test
    void announcesOnlyWhatCommitted() throws Exception {
        onEntry = this::handle;
        store.allowSkips("acked", 1);
        queue.waiting.addAll(List.of("a", "poison", "b"));
        poll();
        assertThat(announced).containsExactly("a", "b");
        assertThat(handled()).containsExactly("a", "b");
        assertThat(queue.settled).containsExactly("reject poison", "ack a", "ack b");
        assertThat(skipsLeft()).isZero();
    }

    @Test
    void aSkipIsNotSpentByAPollThatRollsBack() throws Exception {
        store.allowSkips("acked", 1);
        onEntry = (entry, ctx) -> {
            handle(entry, ctx);
            if (entry.equals("b")) {
                // Fences the poll, so it can't commit.
                store.pause("acked", LANE, true, null, null);
            }
        };
        queue.waiting.addAll(List.of("poison", "b"));
        assertThat(poll()).isEqualTo(TurnEnd.AGAIN);

        assertThat(skipsLeft()).isEqualTo(1);
        assertThat(queue.settled).containsExactly("nack poison", "nack b");
        assertThat(announced).isEmpty();
        assertThat(store.history("acked", 10)).extracting(FeedHistoryEntry::action).doesNotContain("SKIPPED_FAILING");

        store.pause("acked", LANE, false, null, null);
        onEntry = this::handle;
        queue.waiting.addAll(List.of("poison", "b"));
        queue.settled.clear();
        poll();
        assertThat(queue.settled).containsExactly("reject poison", "ack b");
        assertThat(skipsLeft()).isZero();
        assertThat(store.history("acked", 10)).extracting(FeedHistoryEntry::action).contains("SKIPPED_FAILING");
    }

    @Test
    void aCommitThatFailsIsNotBlamedOnTheEntry() throws Exception {
        feed = new Feed<>("acked", new AckedFeed(), FeedOptions.builder().poisonPolicy(PoisonPolicy.DEAD_LETTER).build());
        poller = new FeedPoller(() -> true, failingFirstCommit(tester.dataSource()), store, FeedObserver.NOOP, Map.of());
        onEntry = this::handle;
        queue.waiting.add("a");
        poll();
        assertThat(queue.settled).containsExactly("ack a");
        assertThat(store.row("acked", LANE)).extracting(FeedRow::ingested).isEqualTo(1L);
        assertThat(announced).containsExactly("a");
        assertThat(handled()).containsExactly("a");
    }

    private static DataSource failingFirstCommit(DataSource dataSource) {
        AtomicBoolean failed = new AtomicBoolean();
        return (DataSource) Proxy.newProxyInstance(DataSource.class.getClassLoader(), new Class<?>[] { DataSource.class }, (_, method, args) -> {
            Object result = invoke(method, dataSource, args);
            return !(result instanceof Connection conn) ? result
                : Proxy.newProxyInstance(Connection.class.getClassLoader(), new Class<?>[] { Connection.class }, (_, call, callArgs) -> {
                    if (call.getName().equals("commit") && failed.compareAndSet(false, true)) {
                        throw new SQLException("the connection is gone");
                    }
                    return invoke(call, conn, callArgs);
                });
        });
    }

    private final class FakeQueue implements AckSource<String, String> {
        private final List<String> waiting = new ArrayList<>();
        private final List<String> settled = new ArrayList<>();

        @Override
        public List<String> partitions() {
            return List.of(LANE);
        }

        @Override
        public List<Delivery<String, String>> receive(String lane, int max) {
            List<Delivery<String, String>> out = waiting.stream().map(entry -> Delivery.of(entry, entry)).toList();
            waiting.clear();
            return out;
        }

        @Override
        public void ack(String lane, List<String> receipts) {
            receipts.forEach(receipt -> settled.add("ack " + receipt));
        }

        @Override
        public void nack(String lane, List<String> receipts) {
            receipts.forEach(receipt -> settled.add("nack " + receipt));
        }

        @Override
        public void reject(String lane, List<String> receipts) {
            receipts.forEach(receipt -> settled.add("reject " + receipt));
        }
    }

    private final class AckedFeed implements FeedHandler<String> {
        @Override
        public FeedSource source() {
            return queue;
        }

        @Override
        public void onEntry(String entry, FeedContext ctx) {
            onEntry.accept(entry, ctx);
        }
    }
}
