package io.github.khopland.tidemark.web;

import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Objects;
import java.util.function.Function;

import io.github.khopland.tidemark.FeedEvent;
import io.github.khopland.tidemark.publish.FeedFormat;
import io.github.khopland.tidemark.publish.FeedPage;
import io.github.khopland.tidemark.publish.UpcasterRegistry;

/**
 * CloudEvents 1.0 JSON batch {@link FeedFormat} ({@code application/cloudevents-batch+json}) for
 * serving a {@link io.github.khopland.tidemark.publish.PublishedFeed} as standards-compliant CloudEvents.
 *
 * @param <E> event value type
 */
public final class CloudEventsFormat<E> implements FeedFormat<E> {

    public static final String CONTENT_TYPE = "application/cloudevents-batch+json; charset=utf-8";

    private final String sourceUri;
    private final Function<FeedEvent<E>, String> typeOf;

    private CloudEventsFormat(String sourceUri, Function<FeedEvent<E>, String> typeOf) {
        this.sourceUri = Objects.requireNonNull(sourceUri, "sourceUri");
        this.typeOf = Objects.requireNonNull(typeOf, "typeOf");
    }

    /** Creates a CloudEvents 1.0 batch format using {@code tidemark-type} header (or feed name) as event type. */
    public static <E> CloudEventsFormat<E> of(String sourceUri) {
        return new CloudEventsFormat<>(sourceUri, e ->
            Objects.requireNonNullElse(e.headers().get(UpcasterRegistry.TYPE_HEADER), e.feed()));
    }

    public static <E> CloudEventsFormat<E> of(String sourceUri, Function<FeedEvent<E>, String> typeOf) {
        return new CloudEventsFormat<>(sourceUri, typeOf);
    }

    @Override
    public String contentType() {
        return CONTENT_TYPE;
    }

    @Override
    public byte[] render(FeedPage<E> page) {
        List<FeedEvent<E>> events = page.events();
        StringBuilder sb = new StringBuilder(events.size() * 256 + 16);
        sb.append('[');
        for (int i = 0; i < events.size(); i++) {
            if (i > 0) {
                sb.append(',');
            }
            FeedEvent<E> e = events.get(i);
            sb.append("{\"specversion\":\"1.0\"");
            sb.append(",\"id\":\"").append(escape(e.id().toString())).append('"');
            sb.append(",\"source\":\"").append(escape(sourceUri)).append('"');
            sb.append(",\"type\":\"").append(escape(typeOf.apply(e))).append('"');
            if (e.key() != null) {
                sb.append(",\"subject\":\"").append(escape(e.key())).append('"');
            }
            sb.append(",\"time\":\"").append(e.publishedAt()).append('"');
            sb.append(",\"datacontenttype\":\"").append(escape(e.contentType())).append('"');
            sb.append(",\"tidemarkposition\":").append(e.position());
            String raw = new String(e.encoded(), StandardCharsets.UTF_8);
            if (e.contentType().contains("json") && (raw.startsWith("{") || raw.startsWith("["))) {
                sb.append(",\"data\":").append(raw);
            } else {
                sb.append(",\"data\":\"").append(escape(raw)).append('"');
            }
            sb.append('}');
        }
        sb.append(']');
        return sb.toString().getBytes(StandardCharsets.UTF_8);
    }

    private static String escape(String s) {
        StringBuilder out = new StringBuilder(s.length() + 8);
        for (int i = 0; i < s.length(); i++) {
            char c = s.charAt(i);
            switch (c) {
                case '"' -> out.append("\\\"");
                case '\\' -> out.append("\\\\");
                case '\n' -> out.append("\\n");
                case '\r' -> out.append("\\r");
                case '\t' -> out.append("\\t");
                default -> {
                    if (c < 0x20) {
                        out.append(String.format("\\u%04x", (int) c));
                    } else {
                        out.append(c);
                    }
                }
            }
        }
        return out.toString();
    }
}
