package io.github.khopland.tidemark;

import java.time.Instant;
import org.jspecify.annotations.Nullable;

/**
 * An entry parked under {@link KeyErrorPolicy#PARK_KEY} so a failing shard key never blocks other
 * keys on the same partition.
 */
public record ParkedKey(
    long id,
    String feed,
    String partition,
    String shardKey,
    @Nullable String beforeCursor,
    @Nullable String cursor,
    String error,
    int attempts,
    Instant parkedAt,
    Instant nextRetryAt
) {}
