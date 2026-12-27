package io.github.khopland.tidemark.source;

import java.util.function.Consumer;


/**
 * A push-only feed source with no durable position (e.g. Redis Pub/Sub, core NATS, WebSockets).
 * Wrap in a {@link LiveBridge}.
 */
@FunctionalInterface
public interface LiveSource<E> extends FeedSource {

    AutoCloseable subscribe(String partition, Consumer<? super E> sink) throws Exception;
}
