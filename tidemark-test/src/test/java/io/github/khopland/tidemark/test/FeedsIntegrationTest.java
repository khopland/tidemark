package io.github.khopland.tidemark.test;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;

import io.github.khopland.tidemark.FeedContext;
import io.github.khopland.tidemark.FeedHandler;
import io.github.khopland.tidemark.FeedName;
import io.github.khopland.tidemark.FeedOptions;
import io.github.khopland.tidemark.Feeds;
import io.github.khopland.tidemark.PartitionStatus;
import io.github.khopland.tidemark.PoisonPolicy;
import io.github.khopland.tidemark.Position;
import io.github.khopland.tidemark.ReplayStatus;
import io.github.khopland.tidemark.source.Bounded;
import io.github.khopland.tidemark.source.CursorCodec;
import io.github.khopland.tidemark.source.CursorSource;
import io.github.khopland.tidemark.source.FeedSource;
import io.github.khopland.tidemark.source.LiveBridge;
import io.github.khopland.tidemark.source.Page;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import static org.assertj.core.api.Assertions.assertThat;

final class FeedsIntegrationTest {

    private final List<String> receivedEvents = new CopyOnWriteArrayList<>();
    private final List<String> receivedReplayIds = new CopyOnWriteArrayList<>();
    private final List<String> receivedQueueEvents = new CopyOnWriteArrayList<>();
    private final List<String> receivedLiveEvents = new CopyOnWriteArrayList<>();

    private final BoundedListSource boundedSource = new BoundedListSource();
    private final MemoryQueue<String> queueSource = MemoryQueue.of(Duration.ofSeconds(30));
    private final MemoryPubSub<String> pubSubSource = MemoryPubSub.of();
    private final MemoryQueue<String> dlqSource = MemoryQueue.of(Duration.ofSeconds(30));
    private final AtomicBoolean failQueueCommit = new AtomicBoolean();
    private final AtomicBoolean poisonFixed = new AtomicBoolean();

    @RegisterExtension
    final FeedTester tester = FeedTester.of(
        new OrdersFeed(boundedSource),
        new BrokerFeed(queueSource, failQueueCommit, poisonFixed),
        new DlqFeed(dlqSource),
        new LiveFeed(pubSubSource));

    @Test
    void cursorPagingFilterPauseResumeSeekAndReplay() {
        assertThat(tester.feeds().isRunning()).isTrue();
        boundedSource.append("e1", "skip-noise", "e2", "e3", "e4", "e5");

        tester.read("orders");
        // "skip-noise" was filtered in memory
        assertThat(receivedEvents).containsExactly("e1", "e2", "e3", "e4", "e5");

        List<PartitionStatus> statuses = tester.feed("orders").status().partitions();
        assertThat(statuses).hasSize(1);
        assertThat(statuses.getFirst().cursor()).isEqualTo("6");
        assertThat(statuses.getFirst().itemsIngested()).isEqualTo(5);

        // All-filtered page still advances cursor 
        boundedSource.append("skip-1", "skip-2");
        tester.advanceClock(Duration.ofSeconds(15));
        tester.read("orders");
        assertThat(receivedEvents).hasSize(5);
        assertThat(tester.feed("orders").status().partitions().getFirst().cursor()).isEqualTo("8");

        // Pause prevents new entries from being read
        tester.feed("orders").pause();
        boundedSource.append("e6");
        tester.advanceClock(Duration.ofSeconds(15));
        tester.read("orders");
        assertThat(receivedEvents).containsExactly("e1", "e2", "e3", "e4", "e5");

        // Resume picks up e6
        tester.feed("orders").resume();
        tester.read("orders");
        assertThat(receivedEvents).containsExactly("e1", "e2", "e3", "e4", "e5", "e6");

        // Bounded range replay [2..4] replays e2 and e3 with the id of the replay, without moving live cursor
        String replayId = tester.feed("orders").partition("0").replay(Position.cursor("2"), Position.cursor("4"));
        tester.read("orders");
        assertThat(receivedEvents).containsExactly("e1", "e2", "e3", "e4", "e5", "e6", "e2", "e3");
        assertThat(receivedReplayIds).containsExactly(replayId, replayId);
        assertThat(tester.feed("orders").status().partitions().getFirst().cursor()).isEqualTo("9");

        List<ReplayStatus> allReplays = tester.feed("orders").replays();
        assertThat(allReplays).hasSize(1);
        assertThat(allReplays.getFirst().state()).isEqualTo(ReplayStatus.State.COMPLETED);
        assertThat(allReplays.getFirst().itemsReplayed()).isEqualTo(2);

        // Seek back to 8 re-reads e6
        tester.feed("orders").partition("0").seek(Position.cursor("8"));
        tester.read("orders");
        assertThat(receivedEvents).endsWith("e6");
        assertThat(tester.feed("orders").history(10)).isNotEmpty();
    }

    @Test
    void ackSourceAcksAfterCommitAndNacksOnCommitFailure() {
        queueSource.send("q1").send("q2");
        failQueueCommit.set(true);

        tester.read("broker");
        assertThat(queueSource.size()).isEqualTo(2);
        assertThat(receivedQueueEvents).isEmpty();

        failQueueCommit.set(false);
        tester.advanceClock(Duration.ofSeconds(10));
        tester.read("broker");
        assertThat(receivedQueueEvents).containsExactly("q1", "q2");
        assertThat(queueSource.size()).isZero();
    }

    @Test
    void poisonDeliveryHaltsTheLaneUntilAFixIsDeployed() {
        queueSource.send("q1").send("poison-1").send("q2");

        // q1 before the poison is committed; the poison and q2 go back to the queue
        tester.read("broker");
        assertThat(receivedQueueEvents).containsExactly("q1");
        assertThat(queueSource.size()).isEqualTo(2);
        assertThat(queueSource.deadLetters()).isEmpty();
        PartitionStatus failing = tester.feed("broker").status().partitions().getFirst();
        assertThat(failing.failing()).isTrue();
        assertThat(failing.failures()).isEqualTo(1);
        assertThat(failing.lastError()).contains("failed to filter or route").contains("routing boom");

        // Still failing on retry: nothing is lost or skipped
        tester.advanceClock(Duration.ofSeconds(10));
        tester.read("broker");
        assertThat(queueSource.size()).isEqualTo(2);
        assertThat(tester.feed("broker").status().partitions().getFirst().failures()).isEqualTo(2);

        // "Deploy" a fix: the retry takes everything and the lane is healthy again
        poisonFixed.set(true);
        tester.advanceClock(Duration.ofMinutes(1));
        tester.read("broker");
        assertThat(receivedQueueEvents).containsExactly("q1", "poison-1", "q2");
        assertThat(queueSource.size()).isZero();
        PartitionStatus healthy = tester.feed("broker").status().partitions().getFirst();
        assertThat(healthy.failing()).isFalse();
        assertThat(healthy.failures()).isZero();
        assertThat(healthy.lastError()).isNull();
    }

    @Test
    void skipFailingRejectsOnlyTheFailingDelivery() {
        queueSource.send("poison-1").send("q2");

        tester.read("broker");
        assertThat(tester.feed("broker").status().partitions().getFirst().failing()).isTrue();
        assertThat(queueSource.size()).isEqualTo(2);

        tester.feed("broker").skipFailing();
        tester.read("broker");
        assertThat(receivedQueueEvents).containsExactly("q2");
        assertThat(queueSource.deadLetters()).containsExactly("poison-1");
        PartitionStatus status = tester.feed("broker").status().partitions().getFirst();
        assertThat(status.failing()).isFalse();
        assertThat(status.itemsRejected()).isEqualTo(1);
        assertThat(tester.feed("broker").history(10)).extracting(h -> h.action()).contains("SKIP_FAILING", "SKIPPED_FAILING");

        // The allowance is used up: the next poison halts again
        queueSource.send("poison-2");
        tester.advanceClock(Duration.ofSeconds(10));
        tester.read("broker");
        assertThat(tester.feed("broker").status().partitions().getFirst().failing()).isTrue();
        assertThat(queueSource.deadLetters()).containsExactly("poison-1");
    }

    @Test
    void deadLetterPolicyRejectsPoisonAndKeepsGoing() {
        dlqSource.send("d1").send("poison-d").send("d2");

        tester.read("dlq");
        assertThat(receivedQueueEvents).containsExactly("d1", "d2");
        assertThat(dlqSource.deadLetters()).containsExactly("poison-d");
        assertThat(dlqSource.size()).isZero();
        PartitionStatus status = tester.feed("dlq").status().partitions().getFirst();
        assertThat(status.failing()).isFalse();
        assertThat(status.itemsRejected()).isEqualTo(1);
    }

    @Test
    void liveBridgeDeliversPushedMessages() {
        tester.read("live");
        pubSubSource.publish("price-1");
        pubSubSource.publish("price-2");

        tester.advanceClock(Duration.ofSeconds(10));
        tester.read("live");
        assertThat(receivedLiveEvents).containsExactly("price-1", "price-2");
    }

    @Test
    void directDbWritersInTheBackground() throws Exception {
        try (Connection conn = tester.dataSource().getConnection();
             Statement st = conn.createStatement()) {
            st.execute("CREATE TABLE IF NOT EXISTS direct_audit (val text NOT NULL)");
        }

        MemoryFeed<String> directSource = MemoryFeed.of();
        directSource.append(List.of("keep-1", "drop-me", "keep-2"));
        try (Feeds node = tester.node(feeds -> feeds.handler(new DirectFeed(directSource)).readInBackground(true))) {
            assertThat(node.isRunning()).isTrue();
            long deadline = System.nanoTime() + Duration.ofSeconds(20).toNanos();
            while (System.nanoTime() < deadline && readDirectAudit().size() < 2) {
                Thread.sleep(10);
            }
            assertThat(readDirectAudit()).containsExactly("keep-1", "keep-2");
        }
    }

    private List<String> readDirectAudit() throws Exception {
        List<String> out = new ArrayList<>();
        try (Connection conn = tester.dataSource().getConnection();
             Statement st = conn.createStatement();
             ResultSet rs = st.executeQuery("SELECT val FROM direct_audit")) {
            while (rs.next()) {
                out.add(rs.getString(1));
            }
        }
        return out;
    }

// -------------------------------------------------------------------------
    // Feed handlers
    // -------------------------------------------------------------------------

    @FeedName("orders")
    private final class OrdersFeed implements FeedHandler<String> {
        private final BoundedListSource source;

        OrdersFeed(BoundedListSource source) {
            this.source = source;
        }

        @Override
        public FeedSource source() {
            return source;
        }

        @Override
        public boolean accept(String entry) {
            return !entry.startsWith("skip-");
        }

        @Override
        public void configure(FeedOptions.Builder options) {
            options.pageSize(2).pollInterval(Duration.ofSeconds(10));
        }

        @Override
        public void onEntry(String entry, FeedContext ctx) {
            String replayId = ctx.replayId();
            ctx.afterCommit(() -> {
                receivedEvents.add(entry);
                if (replayId != null) {
                    receivedReplayIds.add(replayId);
                }
            });
        }
    }

    @FeedName("broker")
    private final class BrokerFeed implements FeedHandler<String> {
        private final MemoryQueue<String> source;
        private final AtomicBoolean failCommit;
        private final AtomicBoolean poisonFixed;

        BrokerFeed(MemoryQueue<String> source, AtomicBoolean failCommit, AtomicBoolean poisonFixed) {
            this.source = source;
            this.failCommit = failCommit;
            this.poisonFixed = poisonFixed;
        }

        @Override
        public FeedSource source() {
            return source;
        }

        @Override
        public void configure(FeedOptions.Builder options) {
            options.pageSize(10).pollInterval(Duration.ofSeconds(5));
        }

        @Override
        public void onEntry(String entry, FeedContext ctx) throws Exception {
            if (entry.startsWith("poison") && !poisonFixed.get()) {
                throw new IllegalStateException("routing boom");
            }
            ctx.afterCommit(() -> receivedQueueEvents.add(entry));
            if (failCommit.get()) {
                throw new SQLException("commit boom");
            }
        }
    }

    @FeedName("dlq")
    private final class DlqFeed implements FeedHandler<String> {
        private final MemoryQueue<String> source;

        DlqFeed(MemoryQueue<String> source) {
            this.source = source;
        }

        @Override
        public FeedSource source() {
            return source;
        }

        @Override
        public void configure(FeedOptions.Builder options) {
            options.poisonPolicy(PoisonPolicy.DEAD_LETTER).pollInterval(Duration.ofSeconds(5));
        }

        @Override
        public void onEntry(String entry, FeedContext ctx) {
            if (entry.startsWith("poison")) {
                throw new IllegalStateException("routing boom");
            }
            ctx.afterCommit(() -> receivedQueueEvents.add(entry));
        }
    }

    @FeedName("live")
    private final class LiveFeed implements FeedHandler<String> {
        private final MemoryPubSub<String> pubSubSource;

        LiveFeed(MemoryPubSub<String> pubSubSource) {
            this.pubSubSource = pubSubSource;
        }

        @Override
        public FeedSource source() {
            return LiveBridge.of(pubSubSource, 100, Duration.ofMillis(50), Duration.ofSeconds(10));
        }

        @Override
        public void configure(FeedOptions.Builder options) {
            options.pageSize(10).pollInterval(Duration.ofSeconds(5));
        }

        @Override
        public void onEntry(String entry, FeedContext ctx) {
            ctx.afterCommit(() -> receivedLiveEvents.add(entry));
        }
    }

    @FeedName("direct")
    private final class DirectFeed implements FeedHandler<String> {
        private final MemoryFeed<String> source;

        DirectFeed(MemoryFeed<String> source) {
            this.source = source;
        }

        @Override
        public FeedSource source() {
            return source;
        }

        @Override
        public boolean accept(String entry) {
            return entry.startsWith("keep-");
        }

        @Override
        public void configure(FeedOptions.Builder options) {
            options.pollInterval(Duration.ofSeconds(30));
        }

        @Override
        public void onPage(List<String> entries, FeedContext ctx) throws Exception {
            try (PreparedStatement ps = ctx.connection().prepareStatement("INSERT INTO direct_audit (val) VALUES (?)")) {
                for (String e : entries) {
                    ps.setString(1, e);
                    ps.addBatch();
                }
                ps.executeBatch();
            }
        }
    }

    private static final class BoundedListSource implements CursorSource<String, Long>, Bounded<String, Long> {
        private final List<String> items = new CopyOnWriteArrayList<>();

        void append(String... values) {
            items.addAll(List.of(values));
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
        public Page<String, Long> read(String partition, Long cursor, int max) {
            int start = Math.toIntExact(cursor);
            if (start >= items.size()) {
                return Page.empty(cursor);
            }
            int end = Math.min(items.size(), start + max);
            return Page.of(items.subList(start, end), (long) end, end < items.size());
        }

        @Override
        public Long after(String partition, String entry) {
            int idx = items.indexOf(entry);
            if (idx < 0) {
                throw new IllegalArgumentException("Unknown entry: " + entry);
            }
            return (long) idx + 1;
        }
    }
}
