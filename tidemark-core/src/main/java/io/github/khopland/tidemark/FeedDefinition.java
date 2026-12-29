package io.github.khopland.tidemark;

/**
 * Class-based feed declaration (for Spring beans or modular feed classes) that returns an immutable
 * {@link FeedSpec}.
 */
@FunctionalInterface
public interface FeedDefinition<E> {

    /** Returns the immutable {@link FeedSpec} describing this feed's source, pipeline, and handler. */
    FeedSpec<E> spec();
}
