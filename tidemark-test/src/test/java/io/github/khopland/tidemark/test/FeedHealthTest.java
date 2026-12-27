package io.github.khopland.tidemark.test;

import java.sql.Connection;
import java.sql.Statement;
import java.time.Duration;
import java.util.List;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;

import io.github.khopland.tidemark.FeedContext;
import io.github.khopland.tidemark.FeedHandler;
import io.github.khopland.tidemark.FeedHealth;
import io.github.khopland.tidemark.FeedHealth.Kind;
import io.github.khopland.tidemark.FeedHealth.Problem;
import io.github.khopland.tidemark.FeedHealth.Status;
import io.github.khopland.tidemark.FeedHealthAction;
import io.github.khopland.tidemark.Feeds;
import io.github.khopland.tidemark.source.CursorCodec;
import io.github.khopland.tidemark.source.FeedSource;
import io.github.khopland.tidemark.source.PartitionedSource;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.tuple;

final class FeedHealthTest {

    private final MemoryFeed<String> source = MemoryFeed.of();
    private final AtomicBoolean broken = new AtomicBoolean();

    private final class OrdersFeed implements FeedHandler<String> {
        @Override
        public FeedSource source() {
            return source;
        }

        @Override
        public void onEntry(String entry, FeedContext ctx) {
            if (broken.get()) {
                throw new IllegalStateException("no such customer");
            }
        }
    }

    @RegisterExtension
    final FeedTester tester = FeedTester.of(new OrdersFeed());

    @Test
    void aFailingPartitionIsDownUntilItWorks() {
        tester.read();
        assertThat(health()).isEqualTo(new FeedHealth(Status.UP, List.of(), null));

        fail(tester.feeds());
        assertThat(health().status()).isEqualTo(Status.DOWN);
        assertThat(health().ok()).isFalse();
        assertThat(health().problems()).singleElement().satisfies(problem -> {
            assertThat(problem.feed()).isEqualTo("orders");
            assertThat(problem.partition()).isEqualTo(FeedSource.SINGLE);
            assertThat(problem.kind()).isEqualTo(Kind.FAILING);
            assertThat(problem.detail()).contains("no such customer");
        });

        broken.set(false);
        tester.advanceClock(Duration.ofMinutes(10));
        tester.read();
        assertThat(health().status()).isEqualTo(Status.UP);
    }

    @Test
    void theEffectWaitsForTheGracePeriod() {
        Feeds feeds = tester.node(builder -> builder.handler(new OrdersFeed()).overrideFeedOptions("orders",
            o -> o.healthOnError(FeedHealthAction.DEGRADED).healthGracePeriod(Duration.ofMinutes(5))));
        fail(feeds);
        assertThat(feeds.health().status()).isEqualTo(Status.UP);
        assertThat(feeds.health().problems()).extracting(Problem::kind, Problem::effect)
            .containsExactly(tuple(Kind.FAILING, FeedHealthAction.IGNORE));

        tester.advanceClock(Duration.ofMinutes(5));
        assertThat(feeds.health().status()).isEqualTo(Status.DEGRADED);
        assertThat(feeds.health().ok()).isTrue();
        assertThat(health().status()).as("where it is DOWN at once").isEqualTo(Status.DOWN);
    }

    @Test
    void aPauseIsListedAndCountsIfToldTo() {
        tester.feed("orders").pause("broker maintenance", "kari");
        assertThat(health().status()).isEqualTo(Status.UP);
        assertThat(health().problems()).extracting(Problem::partition, Problem::kind, Problem::effect, Problem::detail)
            .containsExactly(tuple(null, Kind.PAUSED, FeedHealthAction.IGNORE, "kari: broker maintenance"));

        Feeds strict = tester.node(builder -> builder.handler(new OrdersFeed())
            .overrideFeedOptions("orders", o -> o.healthOnPause(FeedHealthAction.DOWN)));
        assertThat(strict.health().status()).isEqualTo(Status.DOWN);
        tester.feed("orders").resume();
        tester.feed("orders").partition(FeedSource.SINGLE).pause();
        assertThat(strict.health().problems()).extracting(Problem::partition).containsExactly(FeedSource.SINGLE);
        tester.feed("orders").partition(FeedSource.SINGLE).complete();
        assertThat(strict.health().problems()).as("nothing is left to read").isEmpty();
    }

    @Test
    void aSourceThatNeverToldItsPartitionsIsFailing() {
        AtomicBoolean reachable = new AtomicBoolean();
        PartitionedSource<String, Long> remote = PartitionedSource.of(() -> {
            if (!reachable.get()) {
                throw new IllegalStateException("connection refused");
            }
            return Set.of("eu");
        }, CursorCodec.number(), _ -> MemoryFeed.of());
        final class RemoteFeed implements FeedHandler<String> {
            @Override
            public FeedSource source() {
                return remote;
            }

            @Override
            public void onEntry(String entry, FeedContext ctx) {}
        }
        Feeds feeds = tester.node(builder -> builder.handler(new RemoteFeed()));
        assertThat(feeds.health().status()).isEqualTo(Status.DOWN);
        assertThat(feeds.health().problems()).singleElement().satisfies(problem -> {
            assertThat(problem.partition()).isNull();
            assertThat(problem.detail()).contains("connection refused");
        });
        reachable.set(true);
        feeds.pollNow();
        assertThat(feeds.health()).isEqualTo(new FeedHealth(Status.UP, List.of(), null));
    }

    @Test
    void aDatabaseThatDoesNotAnswerIsDownAndNotAnException() throws Exception {
        try (Connection locker = tester.dataSource().getConnection(); Statement st = locker.createStatement()) {
            locker.setAutoCommit(false);
            st.execute("LOCK TABLE tidemark.feed IN ACCESS EXCLUSIVE MODE");
            FeedHealth health = health();
            assertThat(health.status()).isEqualTo(Status.DOWN);
            assertThat(health.error()).contains("canceling statement");
            locker.rollback();
        }
        assertThat(health().status()).isEqualTo(Status.UP);
    }

    @Test
    void feedsThatDoNotRunAreStopped() {
        try (Feeds feeds = Feeds.builder(tester.dataSource()).handler(new OrdersFeed()).build()) {
            assertThat(feeds.health().status()).isEqualTo(Status.STOPPED);
        }
        tester.feeds().close();
        assertThat(health().status()).isEqualTo(Status.STOPPED);
        assertThat(health().ok()).isFalse();
    }

    private void fail(Feeds feeds) {
        broken.set(true);
        source.append("order-1");
        feeds.pollNow();
        tester.read(feeds);
    }

    private FeedHealth health() {
        return tester.feeds().health();
    }
}
