package io.github.khopland.tidemark.test;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.function.LongPredicate;

import io.github.khopland.tidemark.FeedEvent;
import io.github.khopland.tidemark.FeedSink;
import io.github.khopland.tidemark.Feeds;
import io.github.khopland.tidemark.publish.FeedPublication;
import io.github.khopland.tidemark.publish.PublishedFeed;
import io.github.khopland.tidemark.publish.PublishedFeeds;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import static org.assertj.core.api.Assertions.assertThat;

/** Events that are old, but that a sink still has to send. */
final class KeepUntilSentTest {

    interface OrderEvents extends PublishedFeed<String> {}

    private final List<String> fast = new CopyOnWriteArrayList<>();
    private final List<String> slow = new CopyOnWriteArrayList<>();

    @RegisterExtension
    final FeedTester tester = FeedTester.of((builder, ds) -> builder.keeperInterval(Duration.ofMillis(50))
        .extension(PublishedFeeds.builder(ds)
            .publish(FeedPublication.of(OrderEvents.class).to("fast", into(fast)).to("slow", into(slow))
                .retention(Duration.ofDays(1)).keepUntilSent(true))
            .build()));

    private PublishedFeeds published() {
        return tester.feeds().extension(PublishedFeeds.class).orElseThrow();
    }

    private static FeedSink<String> into(List<String> sent) {
        return events -> events.stream().map(FeedEvent::value).forEach(sent::add);
    }

    /** The position after which events are left. */
    private long trimmed() throws Exception {
        return number("SELECT trimmed_position FROM tidemark.feed_log WHERE feed_name = 'order-events'");
    }

    private void await(LongPredicate trimmed) throws Exception {
        long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
        while (!trimmed.test(trimmed()) && System.nanoTime() < end) {
            Thread.sleep(10);
        }
        assertThat(trimmed.test(trimmed())).as("trimmed up to %d", trimmed()).isTrue();
    }

    private void append(String... events) {
        OrderEvents feed = published().publisher(OrderEvents.class);
        for (String event : events) {
            feed.append(null, event);
        }
        tester.feeds().pollNow();
    }

    @Test
    void theyStayUntilTheLastSinkHasThem() throws Exception {
        Feeds feeds = tester.feeds();
        append("e1");
        tester.read();
        published().sink(feeds, OrderEvents.class, "slow").pause("they are moving", "kari");
        append("e2", "e3");
        tester.read();
        assertThat(fast).containsExactly("e1", "e2", "e3");
        tester.advanceClock(Duration.ofDays(3));
        await(position -> position == 1); // and so the keeper has been at it since the clock moved

        published().sink(feeds, OrderEvents.class, "slow").resume();
        tester.read();
        assertThat(slow).containsExactly("e1", "e2", "e3");
        await(position -> position == 3);
    }

    @Test
    void aSinkThatWasEndedHoldsNothing() throws Exception {
        published().sink(tester.feeds(), OrderEvents.class, "slow").complete();
        append("e1", "e2");
        tester.read();
        tester.advanceClock(Duration.ofDays(3));
        await(position -> position == 2);
        assertThat(slow).isEmpty();
    }

    @Test
    void anApplicationWithoutSinksLeavesThemToOneThatHasSome() throws Exception {
        tester.feeds().close();
        PublishedFeeds appendingPublished = PublishedFeeds.builder(tester.dataSource())
            .publish(FeedPublication.of(OrderEvents.class).retention(Duration.ofDays(1)).keepUntilSent(true))
            .build();
        try (Feeds appending = tester.node(builder -> builder.keeperInterval(Duration.ofMillis(20))
                .extension(appendingPublished))) {
            appendingPublished.publisher(OrderEvents.class).append(null, "e1");
            tester.advanceClock(Duration.ofDays(3));
            // The keeper numbers events right before it would delete them
            long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
            while (numbered() == 0 && System.nanoTime() < end) {
                Thread.sleep(10);
            }
            assertThat(numbered()).isEqualTo(1);
        }
        tester.feeds().start();
        tester.read();
        assertThat(slow).containsExactly("e1");
    }

    private long numbered() throws Exception {
        return number("SELECT count(*) FROM tidemark.feed_event WHERE position > 0");
    }

    private long number(String query) throws Exception {
        try (var conn = tester.dataSource().getConnection(); var statement = conn.createStatement();
             var rs = statement.executeQuery(query)) {
            rs.next();
            return rs.getLong(1);
        }
    }
}
