package io.github.khopland.tidemark;

import java.net.ConnectException;
import java.net.SocketTimeoutException;
import java.net.http.HttpTimeoutException;
import java.sql.SQLTransientException;
import java.time.Duration;
import java.util.Objects;

import org.jspecify.annotations.Nullable;

/**
 * Classifies exceptions thrown during feed reading or handling so transient infrastructure outages
 * retry with backoff instead of polluting dead letters, while permanent data/validation errors
 * follow {@link PoisonPolicy}.
 */
@FunctionalInterface
public interface ErrorClassifier {

    /** Classification of a failure. */
    enum Kind {
        /** Transient outage (network, timeout, 429/502/503/504, SQL transient): retry with backoff, never dead-letter. */
        TRANSIENT,
        /** Permanent entry/data error (parse failure, invalid payload): eligible for dead-lettering under policy. */
        PERMANENT
    }

    /** Result of classifying an exception, with an optional explicit retry delay (e.g. from HTTP Retry-After). */
    record Classification(Kind kind, @Nullable Duration retryAfter) {
        public Classification {
            Objects.requireNonNull(kind, "kind");
        }

        public static Classification transientError() {
            return new Classification(Kind.TRANSIENT, null);
        }

        public static Classification transientError(Duration retryAfter) {
            return new Classification(Kind.TRANSIENT, Objects.requireNonNull(retryAfter, "retryAfter"));
        }

        public static Classification permanentError() {
            return new Classification(Kind.PERMANENT, null);
        }
    }

    Classification classify(Throwable error);

    /**
     * Default classifier: treats network timeouts, connection errors, and {@link SQLTransientException}
     * as {@link Kind#TRANSIENT}, and all other handler errors as {@link Kind#PERMANENT}.
     */
    static ErrorClassifier defaults() {
        return error -> {
            Throwable cur = error;
            while (cur != null) {
                if (cur instanceof SQLTransientException
                    || cur instanceof SocketTimeoutException
                    || cur instanceof ConnectException
                    || cur instanceof HttpTimeoutException) {
                    return Classification.transientError();
                }
                cur = cur.getCause();
            }
            return Classification.permanentError();
        };
    }
}
