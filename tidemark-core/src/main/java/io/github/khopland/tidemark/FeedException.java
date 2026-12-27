package io.github.khopland.tidemark;

import org.jspecify.annotations.Nullable;

/** Thrown when the database, a source or an event's codec fails, or when the feeds can't start. */
public class FeedException extends RuntimeException {

    public FeedException(String message) {
        super(message);
    }

    public FeedException(String message, @Nullable Throwable cause) {
        super(message, cause);
    }
}
