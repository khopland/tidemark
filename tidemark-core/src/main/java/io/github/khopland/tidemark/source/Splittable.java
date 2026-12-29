package io.github.khopland.tidemark.source;

import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

/**
 * Capability for a {@link Bounded} {@link CursorSource} that can split a cursor range {@code (from, to]}
 * into contiguous, non-overlapping sub-ranges for parallel backfills and replays across the cluster.
 *
 * @param <C> cursor type
 */
public interface Splittable<C> {

    /** One half-open cursor range {@code (from, to]}. */
    record Range<C>(C from, C to) {
        public Range {
            Objects.requireNonNull(from, "from");
            Objects.requireNonNull(to, "to");
        }
    }

    /**
     * Splits {@code (from, to]} into up to {@code chunks} contiguous, non-overlapping sub-ranges.
     *
     * <p>Implementations must return at least one range when {@code from < to}, starting at {@code from}
     * and ending at {@code to}, with each range's {@code from} equal to the previous range's {@code to}.
     */
    List<Range<C>> split(String partition, C from, C to, int chunks) throws Exception;

    /**
     * Evenly splits an integer cursor range {@code (from, to]} into up to {@code chunks} contiguous
     * sub-ranges without signed-overflow issues. Returns a single range when {@code chunks == 1} or
     * {@code to <= from}.
     */
    static List<Range<Long>> splitLong(long from, long to, int chunks) {
        if (chunks < 1) {
            throw new IllegalArgumentException("chunks must be >= 1, not " + chunks);
        }
        if (to <= from || chunks == 1) {
            return List.of(new Range<>(from, to));
        }
        long unsignedSpan = to - from;
        int count = Long.compareUnsigned(unsignedSpan, chunks) < 0 ? (int) unsignedSpan : chunks;
        long base = Long.divideUnsigned(unsignedSpan, count);
        long rem = Long.remainderUnsigned(unsignedSpan, count);
        List<Range<Long>> ranges = new ArrayList<>(count);
        long cursor = from;
        for (int i = 0; i < count; i++) {
            long next = cursor + base + (Long.compareUnsigned(i, rem) < 0 ? 1L : 0L);
            ranges.add(new Range<>(cursor, next));
            cursor = next;
        }
        return List.copyOf(ranges);
    }
}
