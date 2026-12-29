package io.github.khopland.tidemark.micrometer;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;

import io.github.khopland.tidemark.FeedSpec;
import io.github.khopland.tidemark.Feeds;
import io.github.khopland.tidemark.PoisonPolicy;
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

    private final MemoryFeed<String> source = MemoryFeed.of();
    private final MeterRegistry registry = new SimpleMeterRegistry();
    private final ObservationRegistry observations = ObservationRegistry.create();

    private FeedSpec<String> ordersSpec(MemoryFeed<String> src) {
        return FeedSpec.named("orders")
            .from(src)
            .options(o -> o.poisonPolicy(PoisonPolicy.DEAD_LETTER))
            .forEach((entry, _) -> {
                if (entry.value().startsWith("bad")) {
                    throw new IllegalStateException(entry.value());
                }
            });
    }

    @RegisterExtension
    final FeedTester tester = FeedTester.of(builder -> builder.spec(ordersSpec(source))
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
            source.append(List.of("a", "b"));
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
            source.append("bad");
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
        try (Feeds late = Feeds.builder(tester.dataSource()).spec(ordersSpec(MemoryFeed.of())).readInBackground(false).build();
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
        source.append(List.of("a", "bad", "c"));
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
