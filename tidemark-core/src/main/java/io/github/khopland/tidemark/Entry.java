package io.github.khopland.tidemark;

import java.time.Instant;
import java.util.Map;
import java.util.Objects;

import org.jspecify.annotations.Nullable;

/**
 * Envelope passed to Tidemark 2.0 pipeline stages and handlers, carrying both the decoded entry
 * value and its source/runtime metadata (cursor, headers, timestamp, partition, attempt, replay).
 *
 * @param value     the decoded entry value
 * @param feed      the feed name
 * @param partition the partition (or lane) being read
 * @param cursor    the cursor immediately after this entry, if the source is {@link io.github.khopland.tidemark.source.Bounded}
 * @param timestamp optional event timestamp when provided by the source
 * @param headers   immutable metadata headers (never null)
 * @param attempt   1-based delivery/processing attempt count
 * @param replayId  replay id when running inside a replay, or null
 * @param <E>       entry value type
 */
public record Entry<E>(
    E value,
    String feed,
    String partition,
    @Nullable String cursor,
    @Nullable Instant timestamp,
    Map<String, String> headers,
    int attempt,
    @Nullable String replayId
) {

    public Entry {
        Objects.requireNonNull(value, "value");
        Objects.requireNonNull(feed, "feed");
        Objects.requireNonNull(partition, "partition");
        headers = headers == null ? Map.of() : Map.copyOf(headers);
        if (attempt < 1) {
            throw new IllegalArgumentException("attempt must be >= 1, not " + attempt);
        }
    }

    /** Creates an entry with empty headers, null timestamp, and attempt 1. */
    public static <E> Entry<E> of(E value, String feed, String partition, @Nullable String cursor, @Nullable String replayId) {
        return new Entry<>(value, feed, partition, cursor, null, Map.of(), 1, replayId);
    }

    /** Returns a copy of this entry with a transformed value, preserving all metadata. */
    public <T> Entry<T> withValue(T next) {
        return new Entry<>(next, feed, partition, cursor, timestamp, headers, attempt, replayId);
    }

    /** Returns a copy with an incremented attempt counter. */
    public Entry<E> nextAttempt() {
        return new Entry<>(value, feed, partition, cursor, timestamp, headers, attempt + 1, replayId);
    }

    /** Looks up a header by name, or null if absent. */
    public @Nullable String header(String name) {
        return headers.get(Objects.requireNonNull(name, "name"));
    }

    /** True when this entry is being processed as part of a replay. */
    public boolean isReplay() {
        return replayId != null;
    }
}
