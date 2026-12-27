package io.github.khopland.tidemark;

/**
 * Turns the events of a {@link PublishedFeed} into the bytes that are stored, and back.
 *
 * @param <E> event type
 */
public interface EventCodec<E> {

    /** What is stored beside the bytes, and given to sinks as {@link FeedEvent#contentType}, such as {@code json}. */
    String contentType();

    byte[] encode(E event);

    E decode(byte[] bytes);
}
