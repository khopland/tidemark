package io.github.khopland.tidemark.test;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

import io.github.khopland.tidemark.FeedContext;
import io.github.khopland.tidemark.FeedDirection;
import io.github.khopland.tidemark.FeedHandler;
import io.github.khopland.tidemark.FeedName;
import io.github.khopland.tidemark.FeedOptions;
import io.github.khopland.tidemark.FeedStatus;
import io.github.khopland.tidemark.Feeds;
import io.github.khopland.tidemark.PartitionStatus;
import io.github.khopland.tidemark.PeekPage;
import io.github.khopland.tidemark.Position;
import io.github.khopland.tidemark.source.FeedSource;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * End-to-end tests for persistent cross-page deduplication, backward and one-shot reading,
 * {@code stopWhen}, manual completion, synthetic {@code inject}, {@code startPaused}, pause
 * metadata, and read-only peeking.
 */
final class FeedAdvancedFeaturesTest {

    record Entry(String key, int seq) {}

    private final List<String> dedupOut = new CopyOnWriteArrayList<>();
    private final List<String> onceOut = new CopyOnWriteArrayList<>();
    private final List<String> stopOut = new CopyOnWriteArrayList<>();
    private final List<String> backOut = new CopyOnWriteArrayList<>();
    private final List<String> btfOut = new CopyOnWriteArrayList<>();
    private final List<String> pubOut = new CopyOnWriteArrayList<>();
    private final List<String> pausedOut = new CopyOnWriteArrayList<>();

    private final MemoryFeed<Entry> dedupSource = MemoryFeed.of();
    private final MemoryFeed<Entry> onceSource = MemoryFeed.of();
    private final MemoryFeed<Entry> stopSource = MemoryFeed.of();
    private final MemoryFeed<Entry> backSource = MemoryFeed.of();
    private final MemoryFeed<Entry> btfSource = MemoryFeed.of();
    private final MemoryFeed<Entry> pubSource = MemoryFeed.of();
    private final MemoryFeed<Entry> pausedSource = MemoryFeed.of();

    @RegisterExtension
    final FeedTester tester = FeedTester.of(feeds -> feeds
        .handler(new DedupFeed(dedupSource))
        .handler(new OnceFeed(onceSource))
        .handler(new StopFeed(stopSource))
        .handler(new BackFeed(backSource))
        .handler(new BtfFeed(btfSource))
        .handler(new PubFeed(pubSource))
        .handler(new PausedFeed(pausedSource)));

    private void pollFeedOnce(String feedName) {
        tester.feed(feedName).pollNow();
        tester.read(feedName);
    }

    @Test
    void persistentCrossPageDeduplicationAndClear() {
        // Page 1: [a#1, a#2] (within-page dup); Page 2: [b#3, a#4] (cross-page dup); Page 3: [c#5]
        dedupSource.append(List.of(
            new Entry("a", 1),
            new Entry("a", 2),
            new Entry("b", 3),
            new Entry("a", 4),
            new Entry("c", 5)
        ));

        pollFeedOnce("dedup");
        pollFeedOnce("dedup");
        pollFeedOnce("dedup");

        assertThat(dedupOut).containsExactly("a#1", "b#3", "c#5");

        // Clear dedup keys and append "a#6": now accepted
        int cleared = tester.feed("dedup").clearDeduplicationKeys();
        assertThat(cleared).isEqualTo(3);

        dedupSource.append(new Entry("a", 6));
        pollFeedOnce("dedup");
        assertThat(dedupOut).containsExactly("a#1", "b#3", "c#5", "a#6");

        // reset clears dedup keys and replays from beginning
        dedupOut.clear();
        tester.feed("dedup").reset();
        pollFeedOnce("dedup");
        pollFeedOnce("dedup");
        pollFeedOnce("dedup");
        assertThat(dedupOut).containsExactly("a#1", "b#3", "c#5");
    }

    @Test
    void forwardOnceStopWhenAndManualComplete() {
        // 1) FORWARD_ONCE drains existing entries and marks partition completed
        onceSource.append(List.of(new Entry("o1", 1), new Entry("o2", 2), new Entry("o3", 3)));
        pollFeedOnce("once");
        pollFeedOnce("once");
        assertThat(onceOut).containsExactly("o1#1", "o2#2", "o3#3");

        PartitionStatus onceStatus = tester.feed("once").status().partitions().getFirst();
        assertThat(onceStatus.completed()).isTrue();
        assertThat(onceStatus.completedAt()).isNotNull();

        // Further entries are NOT polled once completed
        onceSource.append(new Entry("o4", 4));
        pollFeedOnce("once");
        assertThat(onceOut).containsExactly("o1#1", "o2#2", "o3#3");

        // 2) stopWhen stops before matching entry and marks completed
        stopSource.append(List.of(new Entry("s1", 1), new Entry("s2", 2), new Entry("STOP", 3), new Entry("s4", 4)));
        pollFeedOnce("stop");
        assertThat(stopOut).containsExactly("s1#1", "s2#2");
        assertThat(tester.feed("stop").status().partitions().getFirst().completed()).isTrue();

        // 3) Manual complete stops a running feed, and reset re-enables it
        tester.feed("dedup").complete();
        assertThat(tester.feed("dedup").status().partitions().getFirst().completed()).isTrue();
        dedupSource.append(new Entry("after-complete", 99));
        pollFeedOnce("dedup");
        assertThat(dedupOut).isEmpty();

        tester.feed("dedup").reset();
        assertThat(tester.feed("dedup").status().partitions().getFirst().completed()).isFalse();
        pollFeedOnce("dedup");
        assertThat(dedupOut).containsExactly("after-complete#99");
    }

    @Test
    void backwardAndBackwardThenForwardReading() {
        // Seed entries before seeking/starting backward passes
        for (int i = 1; i <= 5; i++) {
            backSource.append(new Entry("b" + i, i));
            btfSource.append(new Entry("f" + i, i));
        }
        // Reset both feeds now that entries exist so initial cursor = latest (5)
        tester.feed("back").reset();
        tester.feed("btf").reset();

        // BACKWARD_ONCE: reads 5,4 then 3,2 then 1, then marks completed
        pollFeedOnce("back");
        pollFeedOnce("back");
        pollFeedOnce("back");
        assertThat(backOut).containsExactly("b5#5", "b4#4", "b3#3", "b2#2", "b1#1");
        assertThat(tester.feed("back").status().partitions().getFirst().completed()).isTrue();

        // BACKWARD_THEN_FORWARD: scans 5..1 backward, switches to forward cursor 5 (initialScanDone=true)
        pollFeedOnce("btf");
        pollFeedOnce("btf");
        pollFeedOnce("btf");
        assertThat(btfOut).containsExactly("f5#5", "f4#4", "f3#3", "f2#2", "f1#1");

        PartitionStatus btfStatus = tester.feed("btf").status().partitions().getFirst();
        assertThat(btfStatus.completed()).isFalse();
        assertThat(btfStatus.initialScanDone()).isTrue();
        assertThat(btfStatus.cursor()).isEqualTo("5");

        // Append new entries 6, 7 and poll forward: emits only 6, 7
        btfSource.append(List.of(new Entry("f6", 6), new Entry("f7", 7)));
        pollFeedOnce("btf");
        assertThat(btfOut).containsExactly("f5#5", "f4#4", "f3#3", "f2#2", "f1#1", "f6#6", "f7#7");
    }

    @Test
    void injectAppliesFilterAndMutualDeduplicationWithoutMovingCursor() {
        pubSource.append(List.of(new Entry("k1", 1), new Entry("k2", 2)));
        String cursorBefore = tester.feed("pub").status().partitions().getFirst().cursor();

        // Inject: k1 emitted, skip-1 filtered, k1 dup skipped
        int emitted = tester.feeds().of(PubFeed.class).inject(List.of(
            new Entry("k1", 100),
            new Entry("skip-1", 101),
            new Entry("k1", 102)
        ));
        assertThat(emitted).isEqualTo(1);
        assertThat(tester.feed("pub").status().partitions().getFirst().cursor()).isEqualTo(cursorBefore);

        assertThat(pubOut).containsExactly("k1#100");

        // Live poll now reads k1 and k2 from source; k1 is suppressed because inject already claimed it!
        pollFeedOnce("pub");
        assertThat(pubOut).containsExactly("k1#100", "k2#2");
    }

    @Test
    void startPausedPauseMetadataFeedStatusAndReadOnlyPeek() {
        // Per-feed startPaused(true) started paused
        FeedStatus status = tester.feed("paused-feed").status();
        assertThat(status.paused()).isTrue();
        assertThat(status.direction()).isEqualTo(FeedDirection.FORWARD);
        assertThat(status.deduplicated()).isFalse();

        // Pause with metadata updates FeedStatus and PartitionStatus
        tester.feed("dedup").pause("upstream outage", "oncall");
        FeedStatus dedupStatus = tester.feed("dedup").status();
        assertThat(dedupStatus.paused()).isTrue();
        assertThat(dedupStatus.pausedAt()).isNotNull();
        assertThat(dedupStatus.pausedReason()).isEqualTo("upstream outage");
        assertThat(dedupStatus.pausedBy()).isEqualTo("oncall");
        assertThat(dedupStatus.deduplicated()).isTrue();

        tester.feed("dedup").partition(FeedSource.SINGLE).pause("partition hold", "alice");
        PartitionStatus part = tester.feed("dedup").status().partitions().getFirst();
        assertThat(part.paused()).isTrue();
        assertThat(part.pausedReason()).isEqualTo("partition hold");
        assertThat(part.pausedBy()).isEqualTo("alice");

        tester.feed("dedup").resume();
        tester.feed("dedup").partition(FeedSource.SINGLE).resume();
        assertThat(tester.feed("dedup").status().paused()).isFalse();
        assertThat(tester.feed("dedup").status().pausedReason()).isNull();

        // Read-only peek operations never move cursor or emit tasks
        pausedSource.append(List.of(new Entry("p1", 1), new Entry("p2", 2), new Entry("p3", 3), new Entry("p4", 4)));
        String cursorBefore = tester.feed("paused-feed").status().partitions().getFirst().cursor();

        PeekPage<?> beginning = tester.feed("paused-feed").partition(FeedSource.SINGLE).peek(Position.BEGINNING, 2);
        assertThat(beginning.entries()).hasSize(2);
        assertThat(beginning.nextCursor()).isEqualTo("2");
        assertThat(beginning.more()).isTrue();

        PeekPage<?> at2 = tester.feed("paused-feed").partition(FeedSource.SINGLE).peek(Position.cursor("2"), 2);
        assertThat(at2.entries()).hasSize(2);
        assertThat(at2.nextCursor()).isEqualTo("4");

        PeekPage<?> back = tester.feed("paused-feed").partition(FeedSource.SINGLE).peekBackward(Position.cursor("4"), 2);
        assertThat(back.entries()).hasSize(2);
        assertThat(back.nextCursor()).isEqualTo("2");

        PeekPage<?> current = tester.feed("paused-feed").partition(FeedSource.SINGLE).peek(Position.CURRENT, 3);
        assertThat(current.entries()).hasSize(3);

        assertThat(tester.feed("paused-feed").status().partitions().getFirst().cursor()).isEqualTo(cursorBefore);
        assertThat(pausedOut).isEmpty();

        // Global defaultFeedOptions(options -> options.startPaused(true)) starts new feeds paused, unless overridden with startPaused(false)
        MemoryFeed<Entry> globalSrc = MemoryFeed.of();
        MemoryFeed<Entry> optOutSrc = MemoryFeed.of();
        try (Feeds f1 = tester.node(b -> b
            .defaultFeedOptions(options -> options.startPaused(true))
            .handler(new GlobalPausedFeed(globalSrc))
            .handler(new GlobalOptOutFeed(optOutSrc)))) {
            assertThat(f1.feed("global-paused-feed").status().paused()).isTrue();
            assertThat(f1.feed("global-optout-feed").status().paused()).isFalse();
            f1.feed("global-paused-feed").resume();
        }

        try (Feeds f2 = tester.node(b -> b
            .defaultFeedOptions(options -> options.startPaused(true))
            .handler(new GlobalPausedFeed(globalSrc)))) {
            assertThat(f2.feed("global-paused-feed").status().paused()).isFalse();
        }
    }

    // -------------------------------------------------------------------------
    // Feed handlers
    // -------------------------------------------------------------------------

    @FeedName("dedup")
    private final class DedupFeed implements FeedHandler<Entry> {
        private final MemoryFeed<Entry> source;

        DedupFeed(MemoryFeed<Entry> source) {
            this.source = source;
        }

        @Override
        public FeedSource source() {
            return source;
        }

        @Override
        public void configure(FeedOptions.Builder options) {
            options.pageSize(2).pollInterval(Duration.ofSeconds(10));
        }

        @Override
        public String dedupKey(Entry entry) {
            return entry.key();
        }

        @Override
        public void onEntry(Entry entry, FeedContext ctx) {
            String value = entry.key() + "#" + entry.seq();
            ctx.afterCommit(() -> dedupOut.add(value));
        }
    }

    @FeedName("once")
    private final class OnceFeed implements FeedHandler<Entry> {
        private final MemoryFeed<Entry> source;

        OnceFeed(MemoryFeed<Entry> source) {
            this.source = source;
        }

        @Override
        public FeedSource source() {
            return source;
        }

        @Override
        public FeedDirection direction() {
            return FeedDirection.FORWARD_ONCE;
        }

        @Override
        public void configure(FeedOptions.Builder options) {
            options.pageSize(2).pollInterval(Duration.ofSeconds(10));
        }

        @Override
        public void onEntry(Entry entry, FeedContext ctx) {
            String value = entry.key() + "#" + entry.seq();
            ctx.afterCommit(() -> onceOut.add(value));
        }
    }

    @FeedName("stop")
    private final class StopFeed implements FeedHandler<Entry> {
        private final MemoryFeed<Entry> source;

        StopFeed(MemoryFeed<Entry> source) {
            this.source = source;
        }

        @Override
        public FeedSource source() {
            return source;
        }

        @Override
        public boolean stopWhen(Entry entry) {
            return entry.key().equals("STOP");
        }

        @Override
        public void configure(FeedOptions.Builder options) {
            options.pageSize(5).pollInterval(Duration.ofSeconds(10));
        }

        @Override
        public void onEntry(Entry entry, FeedContext ctx) {
            String value = entry.key() + "#" + entry.seq();
            ctx.afterCommit(() -> stopOut.add(value));
        }
    }

    @FeedName("back")
    private final class BackFeed implements FeedHandler<Entry> {
        private final MemoryFeed<Entry> source;

        BackFeed(MemoryFeed<Entry> source) {
            this.source = source;
        }

        @Override
        public FeedSource source() {
            return source;
        }

        @Override
        public FeedDirection direction() {
            return FeedDirection.BACKWARD_ONCE;
        }

        @Override
        public void configure(FeedOptions.Builder options) {
            options.pageSize(2).pollInterval(Duration.ofSeconds(10));
        }

        @Override
        public void onEntry(Entry entry, FeedContext ctx) {
            String value = entry.key() + "#" + entry.seq();
            ctx.afterCommit(() -> backOut.add(value));
        }
    }

    @FeedName("btf")
    private final class BtfFeed implements FeedHandler<Entry> {
        private final MemoryFeed<Entry> source;

        BtfFeed(MemoryFeed<Entry> source) {
            this.source = source;
        }

        @Override
        public FeedSource source() {
            return source;
        }

        @Override
        public FeedDirection direction() {
            return FeedDirection.BACKWARD_THEN_FORWARD;
        }

        @Override
        public void configure(FeedOptions.Builder options) {
            options.pageSize(2).pollInterval(Duration.ofSeconds(10));
        }

        @Override
        public void onEntry(Entry entry, FeedContext ctx) {
            String value = entry.key() + "#" + entry.seq();
            ctx.afterCommit(() -> btfOut.add(value));
        }
    }

    @FeedName("pub")
    private final class PubFeed implements FeedHandler<Entry> {
        private final MemoryFeed<Entry> source;

        PubFeed(MemoryFeed<Entry> source) {
            this.source = source;
        }

        @Override
        public FeedSource source() {
            return source;
        }

        @Override
        public boolean accept(Entry entry) {
            return !entry.key().startsWith("skip");
        }

        @Override
        public String dedupKey(Entry entry) {
            return entry.key();
        }

        @Override
        public void configure(FeedOptions.Builder options) {
            options.pageSize(5).pollInterval(Duration.ofSeconds(10));
        }

        @Override
        public void onEntry(Entry entry, FeedContext ctx) {
            String value = entry.key() + "#" + entry.seq();
            ctx.afterCommit(() -> pubOut.add(value));
        }
    }

    @FeedName("paused-feed")
    private final class PausedFeed implements FeedHandler<Entry> {
        private final MemoryFeed<Entry> source;

        PausedFeed(MemoryFeed<Entry> source) {
            this.source = source;
        }

        @Override
        public FeedSource source() {
            return source;
        }

        @Override
        public void configure(FeedOptions.Builder options) {
            options.startPaused(true).pageSize(5).pollInterval(Duration.ofSeconds(10));
        }

        @Override
        public void onEntry(Entry entry, FeedContext ctx) {
            String value = entry.key() + "#" + entry.seq();
            ctx.afterCommit(() -> pausedOut.add(value));
        }
    }

    @FeedName("global-paused-feed")
    private final class GlobalPausedFeed implements FeedHandler<Entry> {
        private final MemoryFeed<Entry> source;

        GlobalPausedFeed(MemoryFeed<Entry> source) {
            this.source = source;
        }

        @Override
        public FeedSource source() {
            return source;
        }

        @Override
        public void onEntry(Entry entry, FeedContext ctx) {
            ctx.afterCommit(() -> pausedOut.add(entry.key()));
        }
    }

    @FeedName("global-optout-feed")
    private final class GlobalOptOutFeed implements FeedHandler<Entry> {
        private final MemoryFeed<Entry> source;

        GlobalOptOutFeed(MemoryFeed<Entry> source) {
            this.source = source;
        }

        @Override
        public FeedSource source() {
            return source;
        }

        @Override
        public void configure(FeedOptions.Builder options) {
            options.startPaused(false);
        }

        @Override
        public void onEntry(Entry entry, FeedContext ctx) {
            ctx.afterCommit(() -> pausedOut.add(entry.key()));
        }
    }
}
