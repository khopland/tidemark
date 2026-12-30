package io.github.khopland.tidemark.publish;

import java.lang.reflect.Type;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;

import io.github.khopland.tidemark.FeedExtension;
import io.github.khopland.tidemark.FeedSink;
import io.github.khopland.tidemark.StartAt;

import org.jspecify.annotations.Nullable;

/**
 * Where a {@link PublishedFeed} goes: the sinks it is pushed to, the documents it is served as, and
 * how long its events are kept.
 *
 * <pre>{@code
 * FeedPublication.of(OrderEvents.class)
 *     .to("kafka", KafkaSink.topic("orders", "kafka:9092"))
 *     .serve("/feeds/orders.atom", AtomFormat.of("Orders", (event, item) -> item.title(event.value().title())));
 * }</pre>
 *
 * @param name              name of the published feed
 * @param eventType         what is appended to it
 * @param sinks             what it is pushed to, by name
 * @param documents         what it is served as, by path
 * @param retention         how long events are kept, or {@code null} to keep forever ({@link #keepForever()})
 * @param keepUntilSent     whether they are kept longer than that for a sink or local consumer that has not read them
 * @param eventsPerDocument how many events each document has
 * @param <E>               event type
 */
public record FeedPublication<E>(String name, Type eventType, Map<String, Sink<E>> sinks, Map<String, FeedFormat<E>> documents,
                                 @Nullable Duration retention, boolean keepUntilSent, int eventsPerDocument) {

    public static final Duration DEFAULT_RETENTION = Duration.ofDays(7);
    public static final int DEFAULT_EVENTS_PER_DOCUMENT = 50;

    /** A sink, and where in the feed it starts. */
    public record Sink<E>(FeedSink<E> sink, StartAt startAt) {
        public Sink {
            Objects.requireNonNull(sink, "sink");
            Objects.requireNonNull(startAt, "startAt");
        }
    }

    public FeedPublication {
        Objects.requireNonNull(eventType, "eventType");
        if (retention != null && !retention.isPositive()) {
            throw new IllegalArgumentException("retention must be > 0 or null for unlimited retention");
        }
        if (eventsPerDocument < 1) {
            throw new IllegalArgumentException("eventsPerDocument must be >= 1, not " + eventsPerDocument);
        }
        for (String sink : sinks.keySet()) {
            FeedExtension.checkName(relayName(name, sink), name + " to " + sink);
        }
        for (String path : documents.keySet()) {
            if (!path.startsWith("/") || path.contains("?") || path.contains("#")) {
                throw new IllegalArgumentException("A document's path starts with '/' and has no query, not '" + path + "'");
            }
        }
    }

    /** Publishes {@code feed}, to nothing yet. */
    public static <E> FeedPublication<E> of(Class<? extends PublishedFeed<E>> feed) {
        return new FeedPublication<>(resolveName(feed), FeedExtension.typeArgument(feed, PublishedFeed.class), Map.of(), Map.of(),
            DEFAULT_RETENTION, false, DEFAULT_EVENTS_PER_DOCUMENT);
    }

    static String resolveName(Class<?> feed) {
        if (!Objects.requireNonNull(feed, "feed").isInterface()) {
            throw new IllegalArgumentException(feed.getName() + " must be an interface that extends PublishedFeed");
        }
        return FeedExtension.checkName(FeedExtension.resolveName(feed, PublishedFeed.class), feed);
    }

    /** The name a sink's progress is kept and operated under, as a feed of its own. */
    public static String relayName(String feed, String sink) {
        return feed + "-to-" + sink;
    }

    /** Pushes the feed to {@code sink}, starting with the oldest event kept. */
    public FeedPublication<E> to(String name, FeedSink<E> sink) {
        return to(name, sink, StartAt.OLDEST);
    }

    /** Pushes the feed to {@code sink}, starting at {@code startAt}. */
    public FeedPublication<E> to(String name, FeedSink<E> sink, StartAt startAt) {
        return new FeedPublication<>(this.name, eventType, with(sinks, name, new Sink<>(sink, startAt)), documents, retention, keepUntilSent, eventsPerDocument);
    }

    /** Offers the newest events as a document that links to older ones, served via {@link PublishedFeeds#serve}. */
    public FeedPublication<E> serve(String path, FeedFormat<E> format) {
        return new FeedPublication<>(name, eventType, sinks, with(documents, path, format), retention, keepUntilSent, eventsPerDocument);
    }

    /** How long events are kept after they were published (default 7 days). Pass {@code null} or call {@link #keepForever()} for no deletion. */
    public FeedPublication<E> retention(@Nullable Duration retention) {
        return new FeedPublication<>(name, eventType, sinks, documents, retention, keepUntilSent, eventsPerDocument);
    }

    /** Keeps published events indefinitely without automatic retention trimming. */
    public FeedPublication<E> keepForever() {
        return retention(null);
    }

    /** Whether to keep events older than {@link #retention} until every sink and local consumer has read them. */
    public FeedPublication<E> keepUntilSent(boolean keepUntilSent) {
        return new FeedPublication<>(name, eventType, sinks, documents, retention, keepUntilSent, eventsPerDocument);
    }

    /** How many events each served document has (default {@value #DEFAULT_EVENTS_PER_DOCUMENT}). */
    public FeedPublication<E> eventsPerDocument(int eventsPerDocument) {
        return new FeedPublication<>(name, eventType, sinks, documents, retention, keepUntilSent, eventsPerDocument);
    }

    private <T> Map<String, T> with(Map<String, T> destinations, String key, T destination) {
        Map<String, T> all = new LinkedHashMap<>(destinations);
        if (all.putIfAbsent(Objects.requireNonNull(key), Objects.requireNonNull(destination)) != null) {
            throw new IllegalArgumentException("Published feed '" + name + "' already goes to '" + key + "'");
        }
        return all;
    }
}
