package io.github.khopland.tidemark;

import java.time.Instant;
import java.util.List;

import org.jspecify.annotations.Nullable;

/**
 * A feed and its partitions.
 *
 * @param paused       the whole feed is paused
 * @param deduplicated the feed deduplicates entries via {@link FeedSpec#dedupBy}
 * @param deadLetters  how many {@link FeedClient#deadLetters dead letters} there are
 */
public record FeedStatus(
    String feed,
    boolean paused,
    @Nullable Instant pausedAt,
    @Nullable String pausedReason,
    @Nullable String pausedBy,
    FeedDirection direction,
    boolean deduplicated,
    List<PartitionStatus> partitions,
    long deadLetters
) {}
