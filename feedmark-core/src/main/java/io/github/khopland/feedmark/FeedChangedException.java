package io.github.khopland.feedmark;


/**
 * A partition or replay was paused, sought, reset or cancelled while a page of it was handled, or another node has taken it over.
 * The page is rolled back and read again from where the partition is now. That doesn't count as a failure.
 */
public final class FeedChangedException extends RuntimeException {

    public FeedChangedException(String message) {
        super(message);
    }
}
