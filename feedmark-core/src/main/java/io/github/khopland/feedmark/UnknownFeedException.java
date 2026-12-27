package io.github.khopland.feedmark;


/**
 * Thrown when an operation names a feed that this {@link Feeds} does not run. It is an
 * {@link IllegalArgumentException}, so an endpoint can tell it from other mistakes and answer
 * {@code 404 Not Found}.
 */
public final class UnknownFeedException extends IllegalArgumentException {

    private static final long serialVersionUID = 1L;

    private final String feedName;

    public UnknownFeedException(String feedName) {
        super("Unknown feed: '" + feedName + "'");
        this.feedName = feedName;
    }

    /** The name that matched no feed. */
    public String feedName() {
        return feedName;
    }
}
