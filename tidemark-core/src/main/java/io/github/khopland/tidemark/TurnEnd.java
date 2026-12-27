package io.github.khopland.tidemark;

import java.time.Duration;

/** How reading a partition for a while ends, and with that when it is read next. */
sealed interface TurnEnd {

    /** What isn't wrong: read again after {@code delay}. {@code polled} if it was read to its end or for long enough. */
    record Release(Duration delay, boolean polled) implements TurnEnd {}

    /** It failed, and is read again after {@code delay}. */
    record Fail(String error, Duration delay) implements TurnEnd {}

    /** The source doesn't have the partition. It is read again when it does. */
    record Park() implements TurnEnd {}

    /** Something else happened than what the poll expected: read again at once. */
    TurnEnd AGAIN = new Release(Duration.ZERO, false);
}
