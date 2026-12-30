package io.github.khopland.tidemark.test;

import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.SQLException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;
import java.util.stream.IntStream;
import java.util.stream.LongStream;

import io.github.khopland.tidemark.FeedEvent;
import io.github.khopland.tidemark.FeedException;
import io.github.khopland.tidemark.FeedSink;
import io.github.khopland.tidemark.FeedSpec;
import io.github.khopland.tidemark.Feeds;
import io.github.khopland.tidemark.PartitionStatus;
import io.github.khopland.tidemark.Position;
import io.github.khopland.tidemark.StartAt;
import io.github.khopland.tidemark.publish.FeedPublication;
import io.github.khopland.tidemark.publish.PublishedFeed;
import io.github.khopland.tidemark.publish.PublishedFeeds;
import io.github.khopland.tidemark.publish.TransactionBinding;
import io.github.khopland.tidemark.source.FeedSource;

import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Appending to published feeds and sending them to sinks, in a schema other than the default. */
final class PublishedFeedTest {

    interface OrderEvents extends PublishedFeed<String> {
        default void paid(String order) {
            append(order, "paid");
        }
    }

    interface Unpublished extends PublishedFeed<String> {}

    interface Unfinished extends PublishedFeed<String> {
        void paid(String order);
    }

    /** Records what it is sent, and fails while {@code down}. */
    static final class RecordingSink implements FeedSink<String> {
        final List<FeedEvent<String>> events = new CopyOnWriteArrayList<>();
        final AtomicBoolean down = new AtomicBoolean();

        @Override
        public void send(List<FeedEvent<String>> sent) {
            if (down.get()) {
                throw new IllegalStateException("sink is down");
            }
            events.addAll(sent);
        }

        List<String> values() {
            return events.stream().map(FeedEvent::value).toList();
        }
    }

    private static final String RELAY_A = "order-events-to-a";
    private static final String RELAY_B = "order-events-to-b";
    private static final String RELAY_NEW = "order-events-to-new";

    /** The transaction of the calling thread, which appends join. */
    private static final ScopedValue<CallersTransaction> TRANSACTION = ScopedValue.newInstance();

    private final RecordingSink a = new RecordingSink();
    private final RecordingSink b = new RecordingSink();
    private final RecordingSink onlyNew = new RecordingSink();
    private final MemoryFeed<String> inbound = MemoryFeed.of();
    private final AtomicReference<Map<String, String>> trace = new AtomicReference<>(Map.of());
    private final AtomicReference<String> feedHandlerError = new AtomicReference<>();

    @RegisterExtension
    final FeedTester tester = FeedTester.of((builder, ds) -> builder
        .schema("orders_q")
        .keeperInterval(Duration.ofMillis(50))
        .extension(PublishedFeeds.builder(ds)
            .transactions(work -> TRANSACTION.isBound() && TRANSACTION.get().join(work))
            .eventHeaders(() -> trace.get())
            .publish(FeedPublication.of(OrderEvents.class)
                .to("a", a)
                .to("b", b)
                .to("new", onlyNew, StartAt.LATEST)
                .retention(Duration.ofDays(1)))
            .build())
        .overrideFeedOptions(RELAY_A, o -> o.pageSize(2))
        .spec(inboundFeed()));
    private Feeds feeds;
    private PublishedFeeds published;
    private OrderEvents orderEvents;

    @BeforeEach
    void publisher() {
        feeds = tester.feeds();
        published = feeds.extension(PublishedFeeds.class).orElseThrow();
        orderEvents = published.publisher(OrderEvents.class);
    }

    @Test
    void aSinkIsGivenTheWholeEvent() {
        orderEvents.append("order-1", "paid");
        poll(RELAY_A);
        assertThat(a.events).singleElement().satisfies(event -> {
            assertThat(event.feed()).isEqualTo("order-events");
            assertThat(event.key()).isEqualTo("order-1");
            assertThat(event.value()).isEqualTo("paid");
            assertThat(event.position()).isEqualTo(1);
            assertThat(event.contentType()).isEqualTo("text");
            assertThat(event.encoded()).asString(StandardCharsets.UTF_8).isEqualTo("paid");
        });
    }

    @Test
    void manyEventsAreAppendedTogetherInOrder() {
        List<String> values = IntStream.range(0, 50).mapToObj(i -> "v" + i).toList();
        orderEvents.appendAll(List.of(), value -> value);
        orderEvents.appendAll(values, value -> value.endsWith("7") ? null : "k-" + value);
        orderEvents.appendAll(List.of("first", "second"), _ -> "order-1");
        poll(RELAY_B);
        assertThat(b.values()).startsWith(values.toArray(String[]::new)).endsWith("first", "second").hasSize(52);
        assertThat(b.events.get(7).key()).isNull();
        assertThat(b.events.get(8).key()).isEqualTo("k-v8");
        assertThat(b.events).extracting(FeedEvent::id).doesNotHaveDuplicates();
        assertThat(b.events.getLast().key()).isEqualTo("order-1");
    }

    @Test
    void eventsHaveTheHeadersOfTheApplicationAndTheirOwn() throws Exception {
        orderEvents.append("1", "none");
        trace.set(Map.of("traceparent", "00-abc", "type", "unknown"));
        orderEvents.append("2", "traced");
        PublishedFeed<String> typed = orderEvents.withHeaders(Map.of("type", "paid", "note", "æøå, \"quoted\" {NULL}"));
        typed.appendAll(List.of("x", "y"), value -> value);
        try (Connection conn = tester.dataSource().getConnection()) {
            typed.withHeaders(Map.of("note", "")).on(conn).append("5", "on a connection");
        }
        poll(RELAY_B);
        Map<String, String> many = Map.of("traceparent", "00-abc", "type", "paid", "note", "æøå, \"quoted\" {NULL}");
        assertThat(b.events).extracting(FeedEvent::headers).containsExactly(Map.of(), Map.of("traceparent", "00-abc", "type", "unknown"),
            many, many, Map.of("traceparent", "00-abc", "type", "paid", "note", ""));

        for (String bad : List.of("", "tidemark-event-id", "a\0b")) {
            assertThatThrownBy(() -> orderEvents.withHeaders(Map.of(bad, "x")).append(null, "refused"))
                .isInstanceOf(IllegalArgumentException.class);
        }
        List<String> collected = new ArrayList<>();
        OrderEvents inATest = (_, event) -> collected.add(event);
        inATest.withHeaders(Map.of("type", "paid")).append(null, "paid");
        assertThat(collected).containsExactly("paid");
    }

    @Test
    void connectionAppenderFollowsTheCallersTransaction() throws Exception {
        try (Connection conn = tester.dataSource().getConnection()) {
            conn.setAutoCommit(false);
            orderEvents.on(conn).append(null, "rolled back");
            conn.rollback();
            orderEvents.on(conn).append(null, "committed");
            conn.commit();
        }
        poll(RELAY_B);
        assertThat(b.values()).containsExactly("committed");
    }

    @Test
    void appendJoinsTheCallersTransaction() throws Exception {
        try (Connection conn = tester.dataSource().getConnection()) {
            conn.setAutoCommit(false);
            CallersTransaction transaction = new CallersTransaction(conn);
            ScopedValue.where(TRANSACTION, transaction).run(() -> orderEvents.append(null, "rolled back"));
            conn.rollback();
            transaction.joined.clear();
            ScopedValue.where(TRANSACTION, transaction).run(() -> orderEvents.append(null, "committed"));
            conn.commit();
            poll(RELAY_B);
            orderEvents.in(transaction).append(null, "in one that is named");
            assertThat(tester.dataSource().getConnection()).satisfies(other -> {
                try (other; var rs = other.createStatement().executeQuery("SELECT count(*) FROM orders_q.feed_event")) {
                    rs.next();
                    assertThat(rs.getInt(1)).as("events that others see").isEqualTo(1);
                }
            });
            conn.commit();
            transaction.joined.forEach(work -> work.wakeReaders(true));
        }
        awaitWoken(RELAY_B, () -> b.events.size() == 2);
        assertThat(b.values()).containsExactly("committed", "in one that is named");
    }

    @Test
    void aTransactionThatCannotTakeAnEventRefusesIt() {
        PublishedFeed<String> refused = orderEvents.in(_ -> {
            throw new IllegalStateException("this transaction is read-only");
        });
        assertThatThrownBy(() -> refused.append(null, "lost")).hasStackTraceContaining("this transaction is read-only");
        poll(RELAY_B);
        assertThat(b.values()).isEmpty();
    }

    @Test
    void eventsThatCommitOutOfOrderAreNeitherSkippedNorHeldBack() throws Exception {
        try (Connection slow = tester.dataSource().getConnection()) {
            slow.setAutoCommit(false);
            orderEvents.on(slow).append("k", "appended first, committed last");
            orderEvents.append("k", "committed first");
            poll(RELAY_B);
            assertThat(b.values()).containsExactly("committed first");
            slow.commit();
        }
        poll(RELAY_B);
        assertThat(b.values()).containsExactly("committed first", "appended first, committed last");
        assertThat(b.events.get(1).publishedAt()).isAfter(b.events.get(0).publishedAt());
        assertThat(b.events.get(1).appendedAt()).isBefore(b.events.get(0).appendedAt());
    }

    @Test
    void concurrentAppendersAndReadersLoseAndRepeatNothing() throws Exception {
        int writers = 8;
        int each = 40;
        try (ExecutorService pool = Executors.newVirtualThreadPerTaskExecutor()) {
            List<Future<?>> writing = new ArrayList<>();
            for (int w = 0; w < writers; w++) {
                String key = "k" + w;
                writing.add(pool.submit(() -> {
                    for (int i = 0; i < each; i++) {
                        try (Connection conn = tester.dataSource().getConnection()) {
                            conn.setAutoCommit(false);
                            orderEvents.on(conn).append(key, key + ":" + i);
                            Thread.sleep(ThreadLocalRandom.current().nextInt(4));
                            conn.commit();
                        }
                    }
                    return null;
                }));
            }
            AtomicBoolean written = new AtomicBoolean();
            Future<?> serving = pool.submit(() -> {
                while (!written.get()) {
                    published.sink(feeds, OrderEvents.class, "b").partition(FeedSource.SINGLE).peek(Position.BEGINNING, 10); // numbers events as well
                }
            });
            while (writing.stream().anyMatch(f -> !f.isDone())) {
                poll(RELAY_B);
            }
            written.set(true);
            for (Future<?> f : writing) {
                f.get();
            }
            serving.get();
        }
        poll(RELAY_B);
        assertThat(b.events).extracting(FeedEvent::position)
            .containsExactlyElementsOf(LongStream.rangeClosed(1, writers * each).boxed().toList());
        assertThat(b.events).extracting(FeedEvent::id).doesNotHaveDuplicates();
        assertThat(b.events).extracting(FeedEvent::publishedAt).isSorted().doesNotHaveDuplicates();
        for (int w = 0; w < writers; w++) {
            String key = "k" + w;
            assertThat(b.events).filteredOn(e -> key.equals(e.key())).extracting(FeedEvent::value)
                .containsExactlyElementsOf(IntStream.range(0, each).mapToObj(i -> key + ":" + i).toList());
        }
    }

    @Test
    void aSinkThatIsDownHoldsBackNobodyAndCatchesUp() throws Exception {
        a.down.set(true);
        for (int i = 1; i <= 5; i++) {
            orderEvents.append(null, "e" + i);
        }
        pollUntil(RELAY_A, () -> errorOf("a") != null);
        poll(RELAY_B);
        assertThat(b.values()).containsExactly("e1", "e2", "e3", "e4", "e5");
        assertThat(a.events).isEmpty();
        PartitionStatus failing = published.sink(feeds, OrderEvents.class, "a").status().partitions().getFirst();
        assertThat(failing.lastError()).contains("sink is down");
        assertThat(failing.lag()).isEqualTo(5);

        a.down.set(false);
        pollUntil(RELAY_A, () -> a.events.size() >= 5 && errorOf("a") == null); // pages of 2
        assertThat(a.values()).containsExactly("e1", "e2", "e3", "e4", "e5");
        assertThat(a.events).extracting(FeedEvent::id).isEqualTo(b.events.stream().map(FeedEvent::id).toList());
        assertThat(published.sink(feeds, OrderEvents.class, "a").status().partitions().getFirst().lag()).isZero();
    }

    @Test
    void sinksCanStartAtTheLatestEventAndBeReplayed() {
        // Another node appended these before this one first started the sink
        orderEvents.append(null, "old");
        published.sink(feeds, OrderEvents.class, "new").reset();
        orderEvents.append(null, "fresh");
        poll(RELAY_NEW);
        assertThat(onlyNew.values()).containsExactly("fresh");

        published.sink(feeds, OrderEvents.class, "new").partition(FeedSource.SINGLE).replay(Position.cursor("0"), Position.cursor("1"));
        poll(RELAY_NEW);
        assertThat(onlyNew.values()).containsExactly("fresh", "old");
    }

    @Test
    void retentionDeletesOldEventsAndASinkBehindItStopsWithAnError() throws Exception {
        orderEvents.append(null, "e1");
        orderEvents.append(null, "e2");
        poll(RELAY_B);
        tester.advanceClock(Duration.ofHours(25));
        awaitTrimmed(2);
        orderEvents.append(null, "e3");

        poll(RELAY_B);
        assertThat(b.values()).containsExactly("e1", "e2", "e3");
        pollUntil(RELAY_A, () -> errorOf("a") != null);
        assertThat(a.events).isEmpty();
        assertThat(errorOf("a"))
            .contains("Events 1 to 2 of published feed 'order-events' were deleted by its retention");
        assertThatThrownBy(() -> published.sink(feeds, OrderEvents.class, "b").partition(FeedSource.SINGLE).replay(Position.cursor("0"), Position.cursor("3")))
            .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("oldest cursor left is 2");

        published.sink(feeds, OrderEvents.class, "a").partition(FeedSource.SINGLE).seek(Position.BEGINNING);
        pollUntil(RELAY_A, () -> !a.events.isEmpty());
        assertThat(a.values()).containsExactly("e3");
    }

    @Test
    void theInterfaceCanHaveMethodsOfItsOwn() {
        orderEvents.paid("order-1");
        poll(RELAY_B);
        assertThat(b.events).extracting(FeedEvent::key).containsExactly("order-1");
        assertThat(b.values()).containsExactly("paid");
        assertThat(orderEvents).hasToString("PublishedFeed[order-events]").isEqualTo(orderEvents)
            .isNotEqualTo(published.publisher(OrderEvents.class)).hasSameHashCodeAs(orderEvents);

        List<String> collected = new ArrayList<>();
        OrderEvents inATest = (key, event) -> collected.add(key + " " + event);
        inATest.paid("order-2");
        inATest.on(null).append("order-3", "shipped");
        assertThat(collected).containsExactly("order-2 paid", "order-3 shipped");

        assertThatThrownBy(() -> published.publisher(Unfinished.class))
            .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("give paid(...) a body");
    }

    @Test
    void aFeedThatIsAppendedToButNotPublishedFailsTheStart() {
        PublishedFeeds incompletePublished = PublishedFeeds.builder(tester.dataSource()).build();
        try (Feeds incomplete = Feeds.builder(tester.dataSource()).extension(incompletePublished).build()) {
            incompletePublished.publisher(Unpublished.class); // the publication may still be registered
            assertThatThrownBy(incomplete::start).hasStackTraceContaining("add a FeedPublication of Unpublished");
        }
    }

    @Test
    void appendRefusesWhereTheEventWouldBeLostOrRepeated() {
        inbound.append(List.of("in"));
        poll("inbound");
        assertThat(feedHandlerError.get()).contains("feed handler").contains("on(ctx.connection()).append");

        poll(RELAY_B);
        assertThat(b.values()).containsExactly("from feed handler");
    }

    @Test
    void misuseIsExplained() {
        assertThatThrownBy(() -> published.publisher(Unpublished.class))
            .isInstanceOf(IllegalArgumentException.class)
            .hasMessageContaining("'unpublished' isn't published by this application")
            .hasMessageContaining("[order-events]");
        assertThatThrownBy(() -> orderEvents.append("a\0b", "x"))
            .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("NUL");
        assertThatThrownBy(() -> published.sink(feeds, OrderEvents.class, "a").inject(List.of()))
            .isInstanceOf(UnsupportedOperationException.class);
        assertThatThrownBy(() -> FeedPublication.of(OrderEvents.class).to("a", a).to("a", b))
            .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("already goes to 'a'");
        assertThatThrownBy(() -> FeedPublication.of(OrderEvents.class).to("No Spaces", a))
            .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> PublishedFeeds.builder(tester.dataSource())
            .publish(FeedPublication.of(OrderEvents.class))
            .publish(FeedPublication.of(OrderEvents.class))
            .build()).isInstanceOf(IllegalArgumentException.class).hasMessageContaining("Duplicate published feed");
    }

    /** Waits until the keeper has deleted the events up to {@code position}. */
    private void awaitTrimmed(long position) throws InterruptedException {
        long deadline = System.nanoTime() + Duration.ofSeconds(10).toNanos();
        while (System.nanoTime() < deadline) {
            try {
                published.sink(feeds, OrderEvents.class, "b").partition(FeedSource.SINGLE).peek(Position.cursor(Long.toString(position - 1)), 1);
            } catch (FeedException deleted) {
                return;
            }
            Thread.sleep(20);
        }
        throw new AssertionError("Events up to " + position + " were not deleted");
    }

    private void poll(String feed) {
        feeds.feed(feed).pollNow(); // rather than at its next scheduled poll
        tester.read(feed);
    }

    /** For a sink that fails, or a keeper that does something. */
    private void pollUntil(String feed, BooleanSupplier done) throws InterruptedException {
        long deadline = System.nanoTime() + Duration.ofSeconds(10).toNanos();
        while (!done.getAsBoolean()) {
            assertThat(System.nanoTime()).as("polled %s for 10 s", feed).isLessThan(deadline);
            poll(feed);
            Thread.sleep(20);
        }
    }

    /** Doesn't ask for a poll itself. */
    private void awaitWoken(String feed, BooleanSupplier done) throws InterruptedException {
        long deadline = System.nanoTime() + Duration.ofSeconds(10).toNanos();
        while (!done.getAsBoolean() && System.nanoTime() < deadline) {
            tester.read(feed);
            Thread.sleep(5);
        }
    }

    private @Nullable String errorOf(String sink) {
        return published.sink(feeds, OrderEvents.class, sink).status().partitions().getFirst().lastError();
    }

    /** A transaction that somebody else commits, and what was appended in it. */
    private record CallersTransaction(Connection connection, List<Work> joined) implements TransactionBinding {
        CallersTransaction(Connection connection) {
            this(connection, new ArrayList<>());
        }

        @Override
        public boolean join(Work work) throws SQLException {
            work.run(connection);
            joined.add(work);
            return true;
        }
    }

    private FeedSpec<String> inboundFeed() {
        return FeedSpec.named("inbound")
            .from(inbound)
            .forEach((_, ctx) -> {
                try {
                    orderEvents.append(null, "not atomic");
                } catch (IllegalStateException e) {
                    feedHandlerError.set(e.getMessage());
                }
                orderEvents.on(ctx.connection()).append(null, "from feed handler");
            });
    }
}
