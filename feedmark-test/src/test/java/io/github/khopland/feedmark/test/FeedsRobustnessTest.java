package io.github.khopland.feedmark.test;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import io.github.khopland.feedmark.FeedContext;
import io.github.khopland.feedmark.FeedHandler;
import io.github.khopland.feedmark.FeedName;
import io.github.khopland.feedmark.FeedOptions;
import io.github.khopland.feedmark.Feeds;
import io.github.khopland.feedmark.PartitionStatus;
import io.github.khopland.feedmark.PoisonPolicy;
import io.github.khopland.feedmark.Position;
import io.github.khopland.feedmark.ReplayStatus;
import io.github.khopland.feedmark.source.Bounded;
import io.github.khopland.feedmark.source.CursorCodec;
import io.github.khopland.feedmark.source.CursorSource;
import io.github.khopland.feedmark.source.FeedSource;
import io.github.khopland.feedmark.source.Lag;
import io.github.khopland.feedmark.source.Page;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import static org.assertj.core.api.Assertions.assertThat;

/** Regression tests for keeper scheduling, startup with unreachable sources, replays, and feed-wide pause. */
final class FeedsRobustnessTest {

    private final List<String> received = new CopyOnWriteArrayList<>();
    private final MemoryFeed<String> idleSource = MemoryFeed.of();
    private final MemoryFeed<String> multiSource = MemoryFeed.partitioned("a");
    private final SlowLogSource replaySource = new SlowLogSource();
    private final UnreachableSource unreachable = new UnreachableSource();
    private final MemoryFeed<String> brokenSource = MemoryFeed.of();
    private final AtomicBoolean broken = new AtomicBoolean();
    private final HookedSource hooked = new HookedSource();

    @RegisterExtension
    final FeedTester tester = FeedTester.of(feeds -> feeds
        .keeperInterval(Duration.ofMillis(25))
        .handler(new IdleFeed(idleSource))
        .handler(new MultiFeed(multiSource))
        .handler(new ReplayableFeed(replaySource))
        .handler(new UnreachableFeed(unreachable))
        .handler(new HookedFeed(hooked))
        .handler(new BrokenFeed(brokenSource, broken)));

    @Test
    void theKeeperDoesNotPullTheNextPollForward() throws Exception {
        tester.read("idle");
        idleSource.append("late");
        Thread.sleep(200); // several keeper runs
        tester.read("idle");
        assertThat(received).as("the hourly poll is not due").isEmpty();
        tester.advanceClock(Duration.ofHours(2));
        tester.read("idle");
        assertThat(received).containsExactly("late");
    }

    @Test
    void unreachableSourceAtStartupDoesNotStopTheOthersAndIsReadLater() {
        assertThat(tester.feeds().isRunning()).isTrue();
        assertThat(tester.feed("unreachable").status().partitions()).isEmpty();

        unreachable.reachable.set(true);
        unreachable.items.add("hello");
        tester.feeds().pollNow();
        tester.read("unreachable");
        assertThat(received).containsExactly("hello");
    }

    @Test
    void feedsThatWereClosedCanBeStartedAgain() {
        idleSource.append("before");
        tester.read("idle");
        tester.feeds().close();
        assertThat(tester.feeds().isRunning()).isFalse();
        idleSource.append("after");
        tester.feeds().start();
        tester.feeds().start(); // which changes nothing
        tester.read("idle");
        assertThat(received).containsExactly("before", "after");
    }

    @Test
    void replayWaitsThroughEmptyReadsUntilTheRangeIsRead() {
        replaySource.items.addAll(List.of("r0", "r1", "r2"));
        tester.read("replayable");
        received.clear();

        replaySource.emptyReads.set(2);
        String id = tester.feed("replayable").partition("0").replay(Position.cursor("0"), Position.cursor("3"));
        tester.read("replayable");
        assertThat(tester.feed("replayable").replays()).singleElement()
            .extracting(ReplayStatus::state).isEqualTo(ReplayStatus.State.RUNNING);

        for (int i = 0; i < 3; i++) {
            tester.advanceClock(Duration.ofSeconds(15));
            tester.read("replayable");
        }
        ReplayStatus status = tester.feed("replayable").replays().getFirst();
        assertThat(status.id()).isEqualTo(id);
        assertThat(status.state()).isEqualTo(ReplayStatus.State.COMPLETED);
        assertThat(status.itemsReplayed()).isEqualTo(3);
        assertThat(received).containsExactly("r0", "r1", "r2");
    }

    @Test
    void replayPastTheEndOfTheSourceFinishesOnceCaughtUp() {
        replaySource.items.addAll(List.of("r0", "r1"));
        tester.feed("replayable").partition("0").replay(Position.cursor("0"), Position.cursor("100"));
        for (int i = 0; i < 3; i++) {
            tester.read("replayable");
            tester.advanceClock(Duration.ofSeconds(15));
        }
        ReplayStatus status = tester.feed("replayable").replays().stream()
            .filter(r -> r.toCursor().equals("100")).findFirst().orElseThrow();
        assertThat(status.state()).isEqualTo(ReplayStatus.State.COMPLETED);
        assertThat(status.itemsReplayed()).isEqualTo(2);
    }

    @Test
    void pausingAWholeFeedCoversPartitionsFoundLater() {
        unreachable.reachable.set(true);
        tester.feed("multi").pause();
        multiSource.addPartition("b");
        tester.feeds().pollNow();
        assertThat(tester.feed("multi").status().partitions()).extracting(PartitionStatus::partition, PartitionStatus::paused)
            .containsExactly(
                org.assertj.core.groups.Tuple.tuple("a", true),
                org.assertj.core.groups.Tuple.tuple("b", true));

        // Pausing the feed doesn't touch the partitions' own flags
        assertThat(tester.feed("multi").status().partitions()).extracting(PartitionStatus::partitionPaused).containsOnly(false);
        assertThat(tester.feed("multi").status().partitions()).extracting(PartitionStatus::feedPaused).containsOnly(true);

        tester.feed("multi").resume();
        multiSource.addPartition("c");
        tester.feeds().pollNow();
        assertThat(tester.feed("multi").status().partitions()).extracting(PartitionStatus::paused).containsOnly(false);
    }

    @Test
    void resumingAFeedLeavesPartitionsPausedOnTheirOwnPaused() {
        unreachable.reachable.set(true);
        multiSource.addPartition("b");
        tester.feeds().pollNow();

        tester.feed("multi").partition("b").pause();
        tester.feed("multi").pause();
        tester.feed("multi").resume();
        assertThat(tester.feed("multi").status().partitions()).extracting(PartitionStatus::partition, PartitionStatus::paused)
            .containsExactly(
                org.assertj.core.groups.Tuple.tuple("a", false),
                org.assertj.core.groups.Tuple.tuple("b", true));

        // Resuming a partition while its feed is paused keeps it paused by the feed
        tester.feed("multi").pause();
        tester.feed("multi").partition("b").resume();
        PartitionStatus b = tester.feed("multi").status().partitions().get(1);
        assertThat(b.partitionPaused()).isFalse();
        assertThat(b.feedPaused()).isTrue();
        assertThat(b.paused()).isTrue();
    }

    @Test
    void resettingAFeedResumesThePartitionsThatWerePausedOnTheirOwn() {
        unreachable.reachable.set(true);
        multiSource.addPartition("b");
        multiSource.addPartition("c");
        tester.feeds().pollNow();
        tester.feed("multi").partition("b").pause("it failed", "auto-stop");
        tester.feed("multi").partition("c").pause();

        tester.feed("multi").partition("b").reset();
        assertThat(tester.feed("multi").status().partitions()).extracting(PartitionStatus::paused).containsExactly(false, false, true);

        tester.feed("multi").pause();
        tester.feed("multi").reset();
        assertThat(tester.feed("multi").status().partitions()).extracting(PartitionStatus::paused).containsOnly(false);
        assertThat(tester.feed("multi").status().paused()).isFalse();
    }

    @Test
    void pausingAFeedFencesAPollAlreadyRunning() {
        hooked.items.add("m1");
        // The feed is paused while the poll is between its read and its commit
        hooked.onRead = () -> tester.feed("hooked").pause();
        tester.read("hooked");
        assertThat(received).isEmpty();
        PartitionStatus fenced = tester.feed("hooked").status().partitions().getFirst();
        assertThat(fenced.cursor()).isEqualTo("0");
        assertThat(fenced.failing()).isFalse();

        hooked.onRead = () -> { };
        tester.feed("hooked").resume();
        tester.read("hooked");
        assertThat(received).containsExactly("m1");
        assertThat(tester.feed("hooked").status().partitions().getFirst().cursor()).isEqualTo("1");
    }

    @Test
    void failingCursorFeedIsMarkedFailingAndTheKeeperDoesNotHurryItsRetry() throws Exception {
        tester.read("broken");
        broken.set(true);
        brokenSource.append("b1");
        tester.advanceClock(Duration.ofSeconds(15));
        tester.read("broken");

        PartitionStatus failing = tester.feed("broken").status().partitions().getFirst();
        assertThat(failing.failing()).isTrue();
        assertThat(failing.lastError()).contains("decoder boom");

        broken.set(false);
        Thread.sleep(200); // several keeper runs
        tester.read("broken");
        assertThat(received).as("the retry is not due").isEmpty();

        tester.advanceClock(Duration.ofMinutes(1));
        tester.read("broken");
        assertThat(received).containsExactly("b1");
        assertThat(tester.feed("broken").status().partitions().getFirst().failing()).isFalse();
    }

    @Test
    void cursorFeedsAllowDeadLetterAndSkipFailing() {
        try (Feeds node = tester.node(feeds -> feeds.handler(new DeadLetterCursorFeed()))) {
            assertThat(node.feeds()).hasSize(1);
        }
        tester.feed("idle").skipFailing();
        assertThat(tester.feed("idle").status().partitions()).isNotEmpty();
    }

    // -------------------------------------------------------------------------
    // Feed handlers
    // -------------------------------------------------------------------------

    @FeedName("idle")
    private final class IdleFeed implements FeedHandler<String> {
        private final MemoryFeed<String> source;

        IdleFeed(MemoryFeed<String> source) {
            this.source = source;
        }

        @Override
        public FeedSource source() {
            return source;
        }

        @Override
        public void configure(FeedOptions.Builder options) {
            options.pollInterval(Duration.ofHours(1));
        }

        @Override
        public void onEntry(String entry, FeedContext ctx) {
            ctx.afterCommit(() -> received.add(entry));
        }
    }

    @FeedName("multi")
    private final class MultiFeed implements FeedHandler<String> {
        private final MemoryFeed<String> source;

        MultiFeed(MemoryFeed<String> source) {
            this.source = source;
        }

        @Override
        public FeedSource source() {
            return source;
        }

        @Override
        public void configure(FeedOptions.Builder options) {
            options.pollInterval(Duration.ofSeconds(10));
        }

        @Override
        public void onEntry(String entry, FeedContext ctx) {
            ctx.afterCommit(() -> received.add(entry));
        }
    }

    @FeedName("replayable")
    private final class ReplayableFeed implements FeedHandler<String> {
        private final SlowLogSource source;

        ReplayableFeed(SlowLogSource source) {
            this.source = source;
        }

        @Override
        public FeedSource source() {
            return source;
        }

        @Override
        public void configure(FeedOptions.Builder options) {
            options.pageSize(10).pollInterval(Duration.ofSeconds(10));
        }

        @Override
        public void onEntry(String entry, FeedContext ctx) {
            ctx.afterCommit(() -> received.add(entry));
        }
    }

    @FeedName("unreachable")
    private final class UnreachableFeed implements FeedHandler<String> {
        private final UnreachableSource source;

        UnreachableFeed(UnreachableSource source) {
            this.source = source;
        }

        @Override
        public FeedSource source() {
            return source;
        }

        @Override
        public void configure(FeedOptions.Builder options) {
            options.pollInterval(Duration.ofSeconds(10));
        }

        @Override
        public void onEntry(String entry, FeedContext ctx) {
            ctx.afterCommit(() -> received.add(entry));
        }
    }

    @FeedName("hooked")
    private final class HookedFeed implements FeedHandler<String> {
        private final HookedSource source;

        HookedFeed(HookedSource source) {
            this.source = source;
        }

        @Override
        public FeedSource source() {
            return source;
        }

        @Override
        public void configure(FeedOptions.Builder options) {
            options.pollInterval(Duration.ofSeconds(10));
        }

        @Override
        public void onEntry(String entry, FeedContext ctx) {
            ctx.afterCommit(() -> received.add(entry));
        }
    }

    @FeedName("broken")
    private final class BrokenFeed implements FeedHandler<String> {
        private final MemoryFeed<String> source;
        private final AtomicBoolean broken;

        BrokenFeed(MemoryFeed<String> source, AtomicBoolean broken) {
            this.source = source;
            this.broken = broken;
        }

        @Override
        public FeedSource source() {
            return source;
        }

        @Override
        public void configure(FeedOptions.Builder options) {
            options.pollInterval(Duration.ofSeconds(10));
        }

        @Override
        public void onEntry(String entry, FeedContext ctx) {
            if (broken.get()) {
                throw new IllegalStateException("decoder boom");
            }
            ctx.afterCommit(() -> received.add(entry));
        }
    }

    @FeedName("c")
    private final class DeadLetterCursorFeed implements FeedHandler<String> {
        @Override
        public FeedSource source() {
            return MemoryFeed.<String>of();
        }

        @Override
        public void configure(FeedOptions.Builder options) {
            options.poisonPolicy(PoisonPolicy.DEAD_LETTER);
        }

        @Override
        public void onEntry(String entry, FeedContext ctx) {
            ctx.afterCommit(() -> received.add(entry));
        }
    }

    /** A log that can answer with empty reads for a while, as a Kafka consumer's first fetch can. */
    private static final class SlowLogSource implements CursorSource<String, Long>, Bounded<String, Long>, Lag<Long> {
        final List<String> items = new CopyOnWriteArrayList<>();
        final AtomicInteger emptyReads = new AtomicInteger();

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
            if (emptyReads.getAndUpdate(n -> Math.max(0, n - 1)) > 0 || start >= items.size()) {
                return Page.empty(cursor);
            }
            int end = Math.min(items.size(), start + max);
            return Page.of(items.subList(start, end), (long) end, false);
        }

        @Override
        public Long after(String partition, String entry) {
            return (long) items.indexOf(entry) + 1;
        }

        @Override
        public long behind(String partition, Long cursor) {
            return Math.max(0, items.size() - cursor);
        }
    }

    /** A source that runs a hook during each read. */
    private static final class HookedSource implements CursorSource<String, Long> {
        final List<String> items = new CopyOnWriteArrayList<>();
        volatile Runnable onRead = () -> { };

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
            onRead.run();
            int start = Math.toIntExact(cursor);
            if (start >= items.size()) {
                return Page.empty(cursor);
            }
            return Page.of(List.copyOf(items.subList(start, items.size())), (long) items.size(), false);
        }
    }

    /** A source whose broker is down until told otherwise. */
    private static final class UnreachableSource implements CursorSource<String, Long> {
        final AtomicBoolean reachable = new AtomicBoolean();
        final List<String> items = new CopyOnWriteArrayList<>();

        @Override
        public List<String> partitions() {
            if (!reachable.get()) {
                throw new IllegalStateException("broker unreachable");
            }
            return List.of(SINGLE);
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
            return Page.of(List.copyOf(items.subList(start, items.size())), (long) items.size(), false);
        }
    }
}
