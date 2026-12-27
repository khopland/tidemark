package io.github.khopland.tidemark.source;

import java.util.List;


/**
 * What a feed is read from: {@link CursorSource},
 * {@link AckSource}, and {@link LiveSource}.
 */
public interface FeedSource extends AutoCloseable {

    /** Default single-partition name. */
    String SINGLE = "0";

    /**
     * Partitions (or lanes) to read. Each partition is read by at most one node at a time.
     * Defaults to a single partition {@value #SINGLE}.
     */
    default List<String> partitions() throws Exception {
        return List.of(SINGLE);
    }

    /** Called when a node starts using this source. */
    default void open() throws Exception {}

    /** Called when a node stops using this source. */
    @Override
    default void close() throws Exception {}

    /** Human-readable description shown in logs and status views (must omit secrets). */
    default String description() {
        return getClass().getSimpleName();
    }

    /**
     * Whether this source has a capability, which is an interface it implements: {@link ReverseCursorSource},
     * {@link SeeksToLatest}, {@link TimeSeekable}, {@link Bounded} or {@link Lag}. For a wrapper that declares more than
     * what it wraps has.
     */
    default boolean supports(Class<?> capability) {
        return capability.isInstance(this);
    }
}
