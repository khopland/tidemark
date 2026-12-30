package io.github.khopland.tidemark.publish;

/**
 * Turns the events of a {@link PublishedFeed} into the bytes that are stored, and back.
 *
 * @param <E> event type
 */
public interface EventCodec<E> {

    /** What is stored beside the bytes, and given to sinks as {@link io.github.khopland.tidemark.FeedEvent#contentType}, such as {@code json}. */
    String contentType();

    byte[] encode(E event);

    E decode(byte[] bytes);
}
