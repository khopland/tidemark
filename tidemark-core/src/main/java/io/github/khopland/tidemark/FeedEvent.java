package io.github.khopland.tidemark;

import java.time.Instant;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;

import org.jspecify.annotations.Nullable;

/**
 * An event of a feed, as a {@link FeedSink} or format gets it.
 *
 * @param feed        name of the feed
 * @param position    place in the feed, from 1, in the order events were committed
 * @param id          stays the same when the event is delivered again, so consumers can drop repeats
 * @param key         what the event is about, such as an order id, or null
 * @param value       the event
 * @param contentType short content-type tag of {@code encoded}, such as {@code json}
 * @param encoded     the event as its codec stored it
 * @param headers     what the application said about it beside the event itself
 * @param appendedAt  when the application appended it
 * @param publishedAt when it became readable; grows with {@code position}, and no two events share one
 * @param <E>         event type
 */
@SuppressWarnings("ArrayRecordComponent")
public record FeedEvent<E>(
    String feed,
    long position,
    UUID id,
    @Nullable String key,
    E value,
    String contentType,
    byte[] encoded,
    Map<String, String> headers,
    Instant appendedAt,
    Instant publishedAt
) {
    public FeedEvent {
        Objects.requireNonNull(feed, "feed");
        Objects.requireNonNull(id, "id");
        Objects.requireNonNull(value, "value");
        Objects.requireNonNull(contentType, "contentType");
        Objects.requireNonNull(encoded, "encoded");
        headers = Collections.unmodifiableMap(new LinkedHashMap<>(headers));
        Objects.requireNonNull(appendedAt, "appendedAt");
        Objects.requireNonNull(publishedAt, "publishedAt");
    }
}
