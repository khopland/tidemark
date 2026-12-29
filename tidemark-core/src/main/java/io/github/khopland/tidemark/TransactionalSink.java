package io.github.khopland.tidemark;

import java.util.List;
import java.util.Objects;

/**
 * A {@link FeedSink} that writes to the same Postgres database inside the sink's cursor-advance
 * transaction, providing true exactly-once delivery (for example, local projections or pushing tasks
 * to Varde).
 *
 * <p>Unlike a regular {@link FeedSink}, {@link #send(List, FeedContext)} runs <em>inside</em> the
 * commit transaction of the relay page, and {@link #send(List)} is not invoked.
 *
 * @param <E> event type
 */
public interface TransactionalSink<E> extends FeedSink<E> {

    /** Functional sender for {@link #of(Sender)}. */
    @FunctionalInterface
    interface Sender<E> {
        void send(List<FeedEvent<E>> events, FeedContext ctx) throws Exception;
    }

    /** Creates a {@link TransactionalSink} from a lambda. */
    static <E> TransactionalSink<E> of(Sender<E> sender) {
        Objects.requireNonNull(sender, "sender");
        return sender::send;
    }

    /**
     * Writes {@code events} inside the transaction that advances the sink's cursor.
     * SQL executed on {@link FeedContext#connection()} commits atomically with the cursor.
     */
    void send(List<FeedEvent<E>> events, FeedContext ctx) throws Exception;

    @Override
    default void send(List<FeedEvent<E>> events) {
        throw new UnsupportedOperationException("TransactionalSink runs inside a FeedContext transaction");
    }
}
