package io.github.khopland.tidemark;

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
 * OrderEvents orderEvents = feeds.publisher(OrderEvents.class);
 *
 * orderEvents.on(connection).append("order-42", new OrderEvent(...));
 * connection.commit(); // the event is there if the order is
 * }</pre>
 *
 * <p>{@link Feeds#publisher} implements the interface. Where the events go is configured once, in a
 * {@link FeedPublication}: pushed to {@linkplain FeedSink sinks} such as a Kafka topic, served as
 * {@linkplain FeedFormat documents} such as Atom, or both.
 *
 * <p>The interface may have default methods of its own, such as {@code paid(Order order)}, that call
 * {@link #append}. In a test, a lambda that collects the events can stand in for it.
 *
 * <p>The name comes from {@link FeedName @FeedName} or, without one, from the
 * interface's name in kebab case ({@code order-events}).
 *
 * @param <E> event type, encoded with the {@link EventCodecs} of the feeds
 */
public interface PublishedFeed<E> {

    /**
     * Appends {@code event}, in the transaction that the {@link TransactionBinding} of the feeds finds, or at once if there is
     * none. To append in a transaction of your own, use {@link #on(Connection)}.
     *
     * <p>In a {@link FeedHandler} this throws, since the event would be repeated if the page is handled again; use
     * {@link #on(Connection)} with {@link FeedContext#connection()} there.
     *
     * @param key what the event is about, such as an order id, or null. Kafka keeps events with the same
     *            key in order.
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
     * This feed, appending events with these headers: what the application says about them beside the event itself, such as its
     * type or a tenant. Sinks and formats find them in {@link FeedEvent#headers()}, and a Kafka topic gets them as headers of the
     * record. They come on top of those that {@link Feeds.Builder#eventHeaders} gives every event, and replace one of the same name.
     * Names that start with {@code tidemark-} are refused.
     */
    default PublishedFeed<E> withHeaders(Map<String, String> headers) {
        return this;
    }

    /** This feed, appending in the transaction that {@code binding} finds, whatever that of the feeds would. */
    default PublishedFeed<E> in(TransactionBinding binding) {
        return this;
    }
}
