package io.github.khopland.tidemark.micrometer;

import java.util.Objects;

import io.github.khopland.tidemark.FeedObserver;

import io.micrometer.observation.Observation;
import io.micrometer.observation.ObservationRegistry;

/**
 * Opens an {@link Observation} named {@value #NAME} around each page, which is a span if the registry has a tracer. What the
 * handler does is inside it.
 *
 * <p>It has {@code feed} and {@code replay} as low-cardinality values, and {@code partition} as a high-cardinality one. Its name
 * is not one of {@link MicrometerFeedObserver}, so that both can be used.
 */
public final class ObservationFeedObserver implements FeedObserver {

    public static final String NAME = "tidemark.feed.poll";

    private final ObservationRegistry registry;

    public ObservationFeedObserver(ObservationRegistry registry) {
        this.registry = Objects.requireNonNull(registry, "registry");
    }

    @Override
    @SuppressWarnings("MustBeClosedChecker") // the scope returned closes it
    public Scope openPollScope(String feed, String partition, boolean replay) {
        Observation observation = Observation.createNotStarted(NAME, registry)
            .contextualName("poll " + feed)
            .lowCardinalityKeyValue("feed", feed)
            .lowCardinalityKeyValue("replay", Boolean.toString(replay))
            .highCardinalityKeyValue("partition", partition)
            .start();
        Observation.Scope scope = observation.openScope();
        return new Scope() {
            @Override
            public void onError(Throwable error) {
                observation.error(error);
            }

            @Override
            public void close() {
                try {
                    scope.close();
                } finally {
                    observation.stop();
                }
            }
        };
    }
}
