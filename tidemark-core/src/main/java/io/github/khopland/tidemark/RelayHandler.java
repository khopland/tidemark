package io.github.khopland.tidemark;

import java.util.List;

/**
 * Internal metadata and factory for a published-feed sink relay. Supports both external
 * {@link FeedSink} (sent before opening the commit transaction) and {@link TransactionalSink}
 * (executed inside the commit transaction alongside the cursor advance).
 */
final class RelayHandler<E> {

    private final FeedLogSource<E> source;
    private final StartAt startAt;

    RelayHandler(FeedLogSource<E> source, StartAt startAt) {
        this.source = source;
        this.startAt = startAt;
    }

    FeedLogSource<E> source() {
        return source;
    }

    StartAt startAt() {
        return startAt;
    }

    boolean isTransactional() {
        return source.sink() instanceof TransactionalSink<?>;
    }

    /** Sends a non-transactional sink's events before the commit transaction opens. */
    void sendExternal(List<FeedEvent<E>> events) throws Exception {
        FeedSink<E> sink = source.sink();
        if (sink != null && !(sink instanceof TransactionalSink<?>)) {
            sink.send(events);
        }
    }

    /** Sends a transactional sink's events inside the commit transaction. */
    void sendTransactional(List<FeedEvent<E>> events, FeedContext ctx) throws Exception {
        if (source.sink() instanceof TransactionalSink<E> txSink) {
            txSink.send(events, ctx);
        }
    }

    FeedSpec<FeedEvent<E>> toSpec(String relayName) {
        FeedSpec<FeedEvent<E>> base = FeedSpec.named(relayName).from(source);
        if (isTransactional()) {
            return base.forEachPage((entries, ctx) ->
                sendTransactional(entries.stream().map(Entry::value).toList(), ctx));
        }
        return base.forEachPage((_, _) -> {});
    }
}
