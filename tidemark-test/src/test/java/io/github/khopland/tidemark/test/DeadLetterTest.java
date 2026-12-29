package io.github.khopland.tidemark.test;

import java.time.Duration;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.IntStream;

import io.github.khopland.tidemark.DeadLetter;
import io.github.khopland.tidemark.FeedClient;
import io.github.khopland.tidemark.FeedDefinition;
import io.github.khopland.tidemark.FeedDirection;
import io.github.khopland.tidemark.FeedException;
import io.github.khopland.tidemark.FeedHistoryEntry;
import io.github.khopland.tidemark.FeedName;
import io.github.khopland.tidemark.FeedOptions;
import io.github.khopland.tidemark.FeedSpec;
import io.github.khopland.tidemark.PoisonPolicy;
import io.github.khopland.tidemark.Position;
import io.github.khopland.tidemark.source.Bounded;
import io.github.khopland.tidemark.source.CursorCodec;
import io.github.khopland.tidemark.source.Page;
import io.github.khopland.tidemark.source.ReverseCursorSource;

import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** What becomes of entries that are passed by. */
final class DeadLetterTest {

    /** The numbers from 1 up to a last one, without those that are deleted. */
    private static final class Numbers implements ReverseCursorSource<Integer, Long>, Bounded<Integer, Long> {
        private final AtomicInteger last = new AtomicInteger();
        private final Set<Integer> deleted = ConcurrentHashMap.newKeySet();

        private List<Integer> between(long after, long upto) {
            return IntStream.rangeClosed((int) after + 1, (int) Math.min(upto, last.get())).filter(n -> !deleted.contains(n)).boxed().toList();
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
        public Long latest(String partition) {
            return last.longValue();
        }

        @Override
        public Long after(String partition, Integer entry) {
            return entry.longValue();
        }

        @Override
        public Page<Integer, Long> read(String partition, Long cursor, int max) {
            List<Integer> all = between(cursor, Long.MAX_VALUE);
            List<Integer> page = all.subList(0, Math.min(max, all.size()));
            return page.isEmpty() ? Page.empty(cursor) : Page.of(page, page.getLast().longValue(), page.size() < all.size());
        }

        @Override
        public Page<Integer, Long> readBackward(String partition, Long cursor, @Nullable Long stopAfter, int max) {
            List<Integer> all = between(stopAfter != null ? stopAfter : 0, cursor).reversed();
            List<Integer> page = all.subList(0, Math.min(max, all.size()));
            return page.isEmpty() ? Page.empty(cursor) : Page.of(page, page.getLast() - 1L, page.size() < all.size());
        }
    }

    /** Handles numbers, but not those that are broken, and never takes one below zero. */
    private abstract static class Numbered implements FeedDefinition<Integer> {
        final Numbers source = new Numbers();
        final Set<Integer> broken = ConcurrentHashMap.newKeySet();
        final List<Integer> handled = new CopyOnWriteArrayList<>();

        void configure(FeedOptions.Builder options) {
            options.pageSize(4).poisonPolicy(PoisonPolicy.DEAD_LETTER);
        }

        FeedSpec<Integer> baseSpec() {
            return FeedSpec.of(getClass())
                .from(source)
                .options(this::configure)
                .filter(e -> e.value() % 5 != 0)
                .forEach((entry, ctx) -> {
                    int value = entry.value();
                    if (broken.contains(value)) {
                        throw new IllegalStateException(value + " is broken");
                    }
                    ctx.connection(); // what a handler writes there commits with the dead letter
                    ctx.afterCommit(() -> handled.add(value));
                });
        }

        @Override
        public FeedSpec<Integer> spec() {
            return baseSpec();
        }
    }

    @FeedName("forward")
    private static final class Forward extends Numbered {}

    @FeedName("backward")
    private static final class Backward extends Numbered {
        @Override
        public FeedSpec<Integer> spec() {
            return baseSpec().direction(FeedDirection.BACKWARD_ONCE);
        }
    }

    @FeedName("deduplicated")
    private static final class Deduplicated extends Numbered {
        @Override
        public FeedSpec<Integer> spec() {
            return baseSpec().dedupBy(e -> "n" + e.value());
        }
    }

    @FeedName("careful")
    private static final class Careful extends Numbered {
        @Override
        void configure(FeedOptions.Builder options) {
            options.pageSize(4);
        }
    }

    @FeedName("queue")
    private record Queue(MemoryQueue<String> queue) implements FeedDefinition<String> {
        @Override
        public FeedSpec<String> spec() {
            return FeedSpec.of(Queue.class)
                .from(queue)
                .options(o -> o.poisonPolicy(PoisonPolicy.DEAD_LETTER))
                .forEach((entry, _) -> {
                    throw new IllegalStateException("no " + entry.value());
                });
        }
    }

    private final Forward forward = new Forward();
    private final Backward backward = new Backward();
    private final Deduplicated deduplicated = new Deduplicated();
    private final Careful careful = new Careful();
    private final Queue queue = new Queue(MemoryQueue.of(Duration.ofMinutes(5)));

    @RegisterExtension
    final FeedTester tester = FeedTester.of(builder -> {
        backward.source.last.set(12);
        backward.broken.addAll(List.of(3, 11));
        builder.keeperInterval(Duration.ofMillis(50)).definitions(List.of(forward, backward, deduplicated, careful, queue));
    });

    private FeedClient<?> read(String feed) {
        tester.feed(feed).pollNow();
        tester.read(feed);
        return tester.feed(feed);
    }

    private static List<String> cursors(FeedClient<?> feed) {
        return feed.deadLetters(100).stream().map(DeadLetter::cursor).toList();
    }

    @Test
    void anEntryThatIsPassedByIsListedAndHandledLater() {
        forward.source.last.set(12);
        forward.broken.addAll(List.of(1, 6, 7, 12));
        FeedClient<?> feed = read("forward");
        assertThat(forward.handled).containsExactly(2, 3, 4, 8, 9, 11);
        assertThat(cursors(feed)).containsExactly("12", "7", "6", "1");
        DeadLetter six = feed.deadLetters(100).get(2);
        assertThat(six.error()).contains("6 is broken");
        assertThat(six.partition()).isEqualTo("0");
        assertThat(six.retryable()).isTrue();
        assertThat(feed.status().deadLetters()).isEqualTo(4);
        assertThat(feed.peekBackward(Position.cursor("6"), 1).entries()).hasToString("[6]");

        forward.broken.clear();
        assertThat(feed.retryDeadLetter(six.id())).isTrue();
        assertThat(feed.retryDeadLetter(six.id())).as("it is gone").isFalse();
        assertThat(forward.handled).endsWith(11, 6);
        assertThat(feed.retryDeadLetters()).isEqualTo(3);
        assertThat(forward.handled).endsWith(6, 1, 7, 12);
        assertThat(feed.status().deadLetters()).isZero();
        assertThat(feed.status().partitions().getFirst()).satisfies(partition -> {
            assertThat(partition.cursor()).as("the feed stays where it was").isEqualTo("12");
            assertThat(partition.itemsIngested()).isEqualTo(10);
            assertThat(partition.itemsRejected()).isEqualTo(4);
        });
        assertThat(feed.history(1)).singleElement().extracting(FeedHistoryEntry::action, FeedHistoryEntry::detail)
            .containsExactly("RETRY_DEAD_LETTER", "12");
    }

    @Test
    void oneThatFailsAgainStaysWithItsNewError() {
        forward.source.last.set(4);
        forward.broken.addAll(List.of(2, 3));
        FeedClient<?> feed = read("forward");
        forward.broken.remove(3);
        tester.advanceClock(Duration.ofHours(1));
        long two = feed.deadLetters(2).getLast().id();
        assertThatThrownBy(() -> feed.retryDeadLetter(two)).isInstanceOf(FeedException.class).hasRootCauseMessage("2 is broken");
        assertThat(feed.retryDeadLetters()).isEqualTo(1);
        assertThat(feed.deadLetters(100)).singleElement().satisfies(letter -> {
            assertThat(letter.id()).isEqualTo(two);
            assertThat(letter.failedAt()).isAfter(tester.feeds().admin().databaseNow().minusSeconds(600));
        });

        forward.source.deleted.add(2);
        assertThatThrownBy(() -> feed.retryDeadLetter(two)).hasStackTraceContaining("no longer has the entry that ends at 2");
        assertThat(feed.deadLetters(100)).singleElement().extracting(DeadLetter::error).asString().contains("no longer has the entry");
        assertThat(feed.discardDeadLetter(two)).isTrue();
        assertThat(feed.discardDeadLetter(two)).isFalse();
        assertThat(feed.deadLetters(100)).isEmpty();
    }

    @Test
    void onlyOneOfThoseThatRetryAtOnceHandlesIt() throws Exception {
        forward.source.last.set(1);
        forward.broken.add(1);
        FeedClient<?> feed = read("forward");
        forward.broken.clear();
        long id = feed.deadLetters(1).getFirst().id();
        CyclicBarrier together = new CyclicBarrier(6);
        try (ExecutorService threads = Executors.newVirtualThreadPerTaskExecutor()) {
            List<Future<Boolean>> retries = IntStream.range(0, 6).mapToObj(_ -> threads.submit(() -> {
                together.await(30, TimeUnit.SECONDS);
                return feed.retryDeadLetter(id);
            })).toList();
            int handled = 0;
            for (Future<Boolean> retry : retries) {
                handled += retry.get() ? 1 : 0;
            }
            assertThat(handled).isEqualTo(1);
        }
        assertThat(forward.handled).containsExactly(1);
    }

    @Test
    void anEntryOfABackwardFeedIsFoundToo() {
        FeedClient<?> feed = read("backward");
        assertThat(backward.handled).containsExactly(12, 9, 8, 7, 6, 4, 2, 1);
        assertThat(cursors(feed)).containsExactly("3", "11");
        backward.broken.clear();
        assertThat(feed.retryDeadLetters()).isEqualTo(2);
        assertThat(backward.handled).endsWith(1, 11, 3);
    }

    @Test
    void anEntryThatFailsInAReplayTooIsListedOnce() {
        forward.source.last.set(4);
        forward.broken.add(3);
        FeedClient<?> feed = read("forward");
        feed.replay(Position.BEGINNING, Position.cursor("4"));
        tester.read("forward");
        assertThat(feed.replays()).singleElement().satisfies(replay -> assertThat(replay.itemsReplayed()).isEqualTo(3));
        assertThat(cursors(feed)).containsExactly("3");
    }

    @Test
    void anEntryThatWasSeenSinceIsNotHandledAgain() {
        deduplicated.source.last.set(2);
        deduplicated.broken.add(2);
        FeedClient<?> feed = read("deduplicated");
        deduplicated.broken.clear();
        feed.seek(Position.cursor("1"));
        tester.read("deduplicated");
        assertThat(deduplicated.handled).containsExactly(1, 2);
        assertThat(feed.retryDeadLetters()).isEqualTo(1);
        assertThat(deduplicated.handled).containsExactly(1, 2);
        assertThat(feed.deadLetters(1)).isEmpty();
    }

    @Test
    void anEntryThatAnOperatorLetGoIsListed() {
        careful.source.last.set(3);
        careful.broken.add(2);
        FeedClient<?> feed = read("careful");
        assertThat(feed.deadLetters(1)).as("it halts").isEmpty();
        feed.skipFailing();
        tester.read("careful");
        assertThat(careful.handled).containsExactly(1, 3);
        assertThat(cursors(feed)).containsExactly("2");
    }

    @Test
    void aMessageOfAQueueIsListedButCannotBeReadAgain() {
        queue.queue.send("a");
        FeedClient<?> feed = read("queue");
        DeadLetter letter = feed.deadLetters(100).getFirst();
        assertThat(letter.retryable()).isFalse();
        assertThat(letter.error()).contains("no a");
        assertThat(feed.retryDeadLetters()).isZero();
        assertThatThrownBy(() -> feed.retryDeadLetter(letter.id())).isInstanceOf(IllegalStateException.class).hasMessageContaining("queue");
    }

    @Test
    void theyAreForgottenWhenAllIsReadAgainAndWhenTheyAreOld() throws Exception {
        forward.source.last.set(2);
        forward.broken.add(1);
        FeedClient<?> feed = read("forward");
        forward.broken.clear();
        feed.partition("0").reset();
        assertThat(feed.deadLetters(1)).isEmpty();
        tester.read("forward");
        assertThat(forward.handled).containsExactly(2, 1, 2);

        forward.broken.add(3);
        forward.source.last.set(3);
        assertThat(cursors(read("forward"))).containsExactly("3");
        tester.advanceClock(Duration.ofDays(91));
        long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
        while (!feed.deadLetters(1).isEmpty() && System.nanoTime() < end) {
            Thread.sleep(10);
        }
        assertThat(feed.deadLetters(1)).isEmpty();
    }
}
