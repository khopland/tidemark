package io.github.khopland.tidemark.publish;

import java.sql.Connection;
import java.util.Collection;
import java.util.Map;
import java.util.function.Function;

import org.jspecify.annotations.Nullable;

/**
 * A feed this application publishes. Declare an interface for it, and take that interface where you
 * append events:
 *
 * <pre>{@code
 * public interface OrderEvents extends PublishedFeed<OrderEvent> {}
 *
 * OrderEvents orderEvents = published.publisher(OrderEvents.class);
 *
 * orderEvents.on(connection).append("order-42", new OrderEvent(...));
 * connection.commit(); // the event is there if the order is
 * }</pre>
 *
 * <p>{@link PublishedFeeds#publisher} implements the interface. Where the events go is configured once, in a
 * {@link FeedPublication}: pushed to {@linkplain io.github.khopland.tidemark.FeedSink sinks} such as a Kafka topic,
 * served as {@linkplain FeedFormat documents} such as Atom, or both.
 *
 * @param <E> event type, encoded with the {@link EventCodecs} of {@link PublishedFeeds}
 */
public interface PublishedFeed<E> {

    /**
     * Appends {@code event}, in the transaction that the {@link TransactionBinding} finds, or at once if there is
     * none. To append in a transaction of your own, use {@link #on(Connection)}.
     *
     * <p>Inside a feed handler this throws, since the event would be repeated if the page is handled again; use
     * {@link #on(Connection)} with {@link io.github.khopland.tidemark.FeedContext#connection()} there.
     */
    void append(@Nullable String key, E event);

    /** Appends events in this order, as {@link #append} does one, but with one statement for all of them. */
    default void appendAll(Collection<? extends E> events, Function<? super E, ? extends @Nullable String> key) {
        events.forEach(event -> append(key.apply(event), event));
    }

    /** This feed, appending on {@code connection}, in its transaction, which the caller commits. */
    default PublishedFeed<E> on(Connection connection) {
        return this;
    }

    /**
     * This feed, appending events with these headers. They come on top of those that
     * {@link PublishedFeeds.Builder#eventHeaders} gives every event, and replace one of the same name.
     * Names that start with {@code tidemark-} are refused (except schema upcaster headers).
     */
    default PublishedFeed<E> withHeaders(Map<String, String> headers) {
        return this;
    }

    /** This feed, appending in the transaction that {@code binding} finds, whatever the default would. */
    default PublishedFeed<E> in(TransactionBinding binding) {
        return this;
    }
}
