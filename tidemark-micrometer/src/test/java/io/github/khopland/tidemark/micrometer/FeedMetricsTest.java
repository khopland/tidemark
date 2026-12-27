package io.github.khopland.tidemark.micrometer;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;

import io.github.khopland.tidemark.FeedContext;
import io.github.khopland.tidemark.FeedHandler;
import io.github.khopland.tidemark.FeedName;
import io.github.khopland.tidemark.FeedOptions;
import io.github.khopland.tidemark.Feeds;
import io.github.khopland.tidemark.PoisonPolicy;
import io.github.khopland.tidemark.source.FeedSource;
import io.github.khopland.tidemark.test.FeedTester;
import io.github.khopland.tidemark.test.MemoryFeed;

import io.micrometer.core.instrument.Meter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import io.micrometer.observation.Observation;
import io.micrometer.observation.ObservationHandler;
import io.micrometer.observation.ObservationRegistry;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import static org.assertj.core.api.Assertions.assertThat;

final class FeedMetricsTest {

    @FeedName("orders")
    private static final class Orders implements FeedHandler<String> {

        final MemoryFeed<String> source = MemoryFeed.of();

        @Override
        public FeedSource source() {
            return source;
        }

        @Override
        public void configure(FeedOptions.Builder options) {
            options.poisonPolicy(PoisonPolicy.DEAD_LETTER);
        }

        @Override
        public void onEntry(String entry, FeedContext ctx) {
            if (entry.startsWith("bad")) {
                throw new IllegalStateException(entry);
            }
        }
    }

    private final Orders orders = new Orders();
    private final MeterRegistry registry = new SimpleMeterRegistry();
    private final ObservationRegistry observations = ObservationRegistry.create();

    @RegisterExtension
    final FeedTester tester = FeedTester.of(builder -> builder.handler(orders)
        .observer(new MicrometerFeedObserver(registry)).observer(new ObservationFeedObserver(observations)));

    private double gauge(String name) {
        return registry.get(name).tag("feed", "orders").gauge().value();
    }

    private double entries(String name) {
        return registry.get(name).tags("feed", "orders", "replay", "false").counter().count();
    }

    @Test
    void gaugesAreWhatTheDatabaseSays() {
        try (FeedMetrics metrics = new FeedMetrics(tester.feeds(), Duration.ofHours(1))) {
            orders.source.append(List.of("a", "b"));
            tester.read();
            metrics.bindTo(registry);
            metrics.refresh();
            assertThat(gauge(FeedMetrics.FAILING)).isZero();
            assertThat(gauge(FeedMetrics.FAILURES)).isZero();
            assertThat(gauge(FeedMetrics.PAUSED)).isZero();
            assertThat(gauge(FeedMetrics.DEAD_LETTERS)).isZero();
            assertThat(gauge(FeedMetrics.CURSOR_AGE)).isBetween(0.0, 60.0);
            assertThat(registry.get(FeedMetrics.STATUS_AGE).gauge().value()).isBetween(0.0, 60.0);

            tester.feed("orders").pause();
            tester.advanceClock(Duration.ofHours(1));
            metrics.refresh();
            assertThat(gauge(FeedMetrics.PAUSED)).isEqualTo(1);
            assertThat(gauge(FeedMetrics.CURSOR_AGE)).isBetween(3600.0, 3700.0);

            tester.feed("orders").resume();
            orders.source.append("bad");
            tester.read();
            metrics.refresh();
            assertThat(gauge(FeedMetrics.DEAD_LETTERS)).isEqualTo(1);
        }
    }

    @Test
    void aPartitionThatIsCompletedHasNoGauges() {
        try (FeedMetrics metrics = new FeedMetrics(tester.feeds(), Duration.ofHours(1))) {
            metrics.bindTo(registry);
            tester.read();
            metrics.refresh();
            assertThat(registry.find(FeedMetrics.PAUSED).gauges()).hasSize(1);
            tester.feed("orders").complete();
            metrics.refresh();
            assertThat(registry.find(FeedMetrics.PAUSED).gauges()).isEmpty();
            assertThat(registry.find(FeedMetrics.DEAD_LETTERS).gauges()).hasSize(1);
        }
    }

    @Test
    void theyComeByThemselvesOnceTheFeedsRun() throws Exception {
        try (Feeds late = Feeds.builder(tester.dataSource()).handler(new Orders()).readInBackground(false).build();
             FeedMetrics metrics = new FeedMetrics(late)) {
            metrics.bindTo(registry);
            assertThat(registry.get(FeedMetrics.STATUS_AGE).gauge().value()).isNaN();
            late.start();
            long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
            while (registry.find(FeedMetrics.DEAD_LETTERS).gauge() == null && System.nanoTime() < end) {
                Thread.sleep(10);
            }
            assertThat(gauge(FeedMetrics.DEAD_LETTERS)).isZero();
        }
    }

    @Test
    void pollsAreTimedAndCountedAndObserved() {
        List<String> observed = new CopyOnWriteArrayList<>();
        observations.observationConfig().observationHandler(new ObservationHandler<>() {
            @Override
            public void onStop(Observation.Context context) {
                observed.add(context.getContextualName() + " " + context.getLowCardinalityKeyValue("replay").getValue());
            }

            @Override
            public boolean supportsContext(Observation.Context context) {
                return context.getName().equals(ObservationFeedObserver.NAME);
            }
        });
        orders.source.append(List.of("a", "bad", "c"));
        tester.read();
        assertThat(entries(MicrometerFeedObserver.RAW)).isEqualTo(3);
        assertThat(entries(MicrometerFeedObserver.ACCEPTED)).isEqualTo(3);
        assertThat(entries(MicrometerFeedObserver.INGESTED)).isEqualTo(2);
        assertThat(entries(MicrometerFeedObserver.REJECTED)).isEqualTo(1);
        assertThat(registry.get(MicrometerFeedObserver.POLLS).tags("feed", "orders", "outcome", "processed").timer().count()).isPositive();
        assertThat(observed).isNotEmpty().containsOnly("poll orders false");
        assertThat(registry.getMeters()).extracting(Meter::getId).noneMatch(id -> id.getTag("partition") != null);
    }
}
