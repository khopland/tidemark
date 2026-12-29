package io.github.khopland.tidemark;

import java.time.Duration;
import java.util.Objects;

import org.jspecify.annotations.Nullable;

/**
 * Explicit control-flow outcome returned by Tidemark 2.0 handlers, replacing exceptions for
 * retry, dead-letter, skip, and pause decisions.
 */
public sealed interface Outcome {

    Ok OK = new Ok();
    Skip SKIP = new Skip();

    /** Entry (or page) handled normally; advance cursor and commit. */
    record Ok() implements Outcome {}

    /** Entry intentionally ignored; advance cursor without counting as ingested. */
    record Skip() implements Outcome {}

    /** Transient failure: roll back this page and retry after {@code delay}. */
    record RetryAfter(Duration delay, @Nullable String reason) implements Outcome {
        public RetryAfter {
            Objects.requireNonNull(delay, "delay");
            if (delay.isNegative()) {
                throw new IllegalArgumentException("delay must be >= 0, not " + delay);
            }
        }
    }

    /** Permanent poison entry: roll back its savepoint and record a dead letter (or halt per policy). */
    record DeadLetter(String reason, @Nullable Throwable cause) implements Outcome {
        public DeadLetter {
            Objects.requireNonNull(reason, "reason");
        }
    }

    /** Fatal condition: roll back and pause this partition with {@code reason}. */
    record Pause(String reason) implements Outcome {
        public Pause {
            Objects.requireNonNull(reason, "reason");
        }
    }

    static Outcome ok() {
        return OK;
    }

    static Outcome skip() {
        return SKIP;
    }

    static Outcome retryAfter(Duration delay) {
        return new RetryAfter(delay, null);
    }

    static Outcome retryAfter(Duration delay, String reason) {
        return new RetryAfter(delay, Objects.requireNonNull(reason, "reason"));
    }

    static Outcome deadLetter(String reason) {
        return new DeadLetter(reason, null);
    }

    static Outcome deadLetter(String reason, Throwable cause) {
        return new DeadLetter(reason, Objects.requireNonNull(cause, "cause"));
    }

    static Outcome pause(String reason) {
        return new Pause(reason);
    }
}
