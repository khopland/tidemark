package io.github.khopland.tidemark.publish;

import java.time.Instant;
import java.util.List;
import java.util.Objects;

import io.github.khopland.tidemark.FeedEvent;

/**
 * Direct read access to a local {@link PublishedFeed}'s event log, for custom HTTP endpoints
 * (such as legacy sequence-paged {@code /api/feed/{name}/{sequence}?size=...&backward=...} and
 * {@code /api/feed/{name}/limit} contracts) or diagnostic tools.
 *
 * @param <E> event type
 */
public interface PublishedFeedReader<E> {

    /**
     * One page of published events with the log's current boundaries.
     *
     * @param events  the events in requested order (oldest first for forward, newest first for backward)
     * @param trimmed highest position deleted by retention (0 while nothing has been deleted)
     * @param last    highest numbered position currently in the log
     * @param more    whether further events exist in the requested direction beyond this page
     * @param <E>     event type
     */
    record Page<E>(List<FeedEvent<E>> events, long trimmed, long last, boolean more) {
        public Page {
            events = List.copyOf(Objects.requireNonNull(events, "events"));
        }
    }

    /** The persisted name of the published feed. */
    String name();

    /**
     * Reads up to {@code limit} events strictly after {@code after} ({@code position > after}),
     * oldest first. Numbers any pending unnumbered events first.
     */
    Page<E> readForward(long after, int limit);

    /**
     * Reads up to {@code limit} events at or before {@code uptoInclusive} ({@code position <= uptoInclusive}),
     * newest first. Numbers any pending unnumbered events first.
     */
    Page<E> readBackward(long uptoInclusive, int limit);

    /** Numbers all pending events and returns the highest published sequence position (0 if empty). */
    long latestPosition();

    /** Returns the highest position deleted by retention (0 while nothing has been deleted). */
    long trimmedPosition();

    /** Returns the position immediately before the first event published at or after {@code time}. */
    long positionAt(Instant time);

    /** Returns how many events exist after {@code position} (including unnumbered ones). */
    long behind(long position);
}
