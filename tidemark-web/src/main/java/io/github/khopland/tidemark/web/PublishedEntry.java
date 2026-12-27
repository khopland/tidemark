package io.github.khopland.tidemark.web;

import java.time.Instant;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;

import com.fasterxml.jackson.annotation.JsonInclude;
import org.jspecify.annotations.Nullable;

/**
 * An event read by a {@link PublishedFeedSource}, as {@link SequenceJsonFormat} wrote it.
 *
 * @param position    its place in the published feed
 * @param id          stays the same when the event is read again
 * @param key         what it is about, if the publisher said
 * @param payload     the event
 * @param headers     what the publisher said about it beside the event itself. Left out of the document if there are none
 * @param appendedAt  when the publisher's transaction appended it
 * @param publishedAt when the publisher gave it its position
 */
public record PublishedEntry<E>(long position, UUID id, @Nullable String key, E payload,
                                @JsonInclude(JsonInclude.Include.NON_EMPTY) Map<String, String> headers, Instant appendedAt,
                                Instant publishedAt) {

    public PublishedEntry {
        Objects.requireNonNull(id, "id");
        Objects.requireNonNull(payload, "payload");
        headers = headers == null ? Map.of() : Collections.unmodifiableMap(new LinkedHashMap<>(headers));
    }
}
