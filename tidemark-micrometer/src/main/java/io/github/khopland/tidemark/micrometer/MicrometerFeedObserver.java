package io.github.khopland.tidemark.micrometer;

import java.time.Duration;
import java.util.Locale;
import java.util.Objects;

import io.github.khopland.tidemark.FeedObserver;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Tags;
import io.micrometer.core.instrument.Timer;

/**
 * Times the pages this node reads, and counts their entries. Each node has its own numbers, so add them up.
 *
 * <pre>{@code
 * Feeds.builder(dataSource).observer(new MicrometerFeedObserver(registry))
 * }</pre>
 *
 * <ul>
 *   <li>{@value #POLLS}: a timer, with the tag {@code outcome}: {@code processed}, {@code empty}, {@code failed} or {@code stopped}
 *   <li>{@value #RAW}: entries that were read
 *   <li>{@value #ACCEPTED}: those that the handler's filter left
 *   <li>{@value #INGESTED}: those that were handled, so without those seen before
 *   <li>{@value #REJECTED}: those that became dead letters
 * </ul>
 *
 * <p>All have the tags {@code feed} and {@code replay}. The partition is not among them, since a feed can have many.
 */
public final class MicrometerFeedObserver implements FeedObserver {

    public static final String POLLS = "tidemark.feed.polls";
    public static final String RAW = "tidemark.feed.entries.raw";
    public static final String ACCEPTED = "tidemark.feed.entries.accepted";
    public static final String INGESTED = "tidemark.feed.entries.ingested";
    public static final String REJECTED = "tidemark.feed.entries.rejected";

    private final MeterRegistry registry;

    public MicrometerFeedObserver(MeterRegistry registry) {
        this.registry = Objects.requireNonNull(registry, "registry");
    }

    @Override
    public void onPollCompleted(Poll poll) {
        Tags tags = Tags.of("feed", poll.feed(), "replay", Boolean.toString(poll.replay()));
        Timer.builder(POLLS).description("Pages that were read and handled")
            .tags(tags).tag("outcome", poll.outcome().name().toLowerCase(Locale.ROOT)).register(registry)
            .record(Duration.ofNanos(poll.durationNanos()));
        count(RAW, "Entries that were read", tags, poll.raw());
        count(ACCEPTED, "Entries that the filter left", tags, poll.accepted());
        count(INGESTED, "Entries that were handled", tags, poll.ingested());
        count(REJECTED, "Entries that became dead letters", tags, poll.rejected());
    }

    /** Registers the counter at 0 too, since the first increase of one that wasn't there is lost on Prometheus. */
    private void count(String name, String description, Tags tags, int entries) {
        Counter.builder(name).description(description).tags(tags).register(registry).increment(entries);
    }
}
