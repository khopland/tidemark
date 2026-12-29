package io.github.khopland.tidemark;

import java.time.Instant;

import org.jspecify.annotations.Nullable;

/**
 * A recorded divergence between a shadow/canary feed and its baseline feed at a specific cursor.
 */
public record ShadowDiff(
    long id,
    String shadowFeed,
    String baselineFeed,
    String partition,
    @Nullable String cursor,
    String baselineHash,
    String shadowHash,
    @Nullable String detail,
    Instant detectedAt
) {}
