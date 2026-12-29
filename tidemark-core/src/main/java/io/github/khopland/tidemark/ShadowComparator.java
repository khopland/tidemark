package io.github.khopland.tidemark;

import java.util.Objects;
import java.util.function.Function;

import org.jspecify.annotations.Nullable;

/**
 * Compares a shadow/canary feed's output against its baseline feed for each processed entry.
 * Return {@code null} when both agree, or a {@link Mismatch} to record a {@link ShadowDiff}.
 *
 * @param <E> entry value type
 */
@FunctionalInterface
public interface ShadowComparator<E> {

    /** A detected divergence between baseline and shadow outputs. */
    record Mismatch(String baselineHash, String shadowHash, @Nullable String detail) {
        public Mismatch {
            Objects.requireNonNull(baselineHash, "baselineHash");
            Objects.requireNonNull(shadowHash, "shadowHash");
        }
    }

    /** Returns {@code null} if baseline and shadow agree for {@code entry}, or a {@link Mismatch}. */
    @Nullable Mismatch compare(Entry<E> entry) throws Exception;

    /**
     * Convenience comparator comparing two computed values (for example V1 vs V2 projections or
     * serialized JSON outputs). Equal values produce {@code null}; differing values record both.
     */
    static <E> ShadowComparator<E> comparing(
        Function<Entry<E>, @Nullable Object> baselineFn,
        Function<Entry<E>, @Nullable Object> shadowFn
    ) {
        Objects.requireNonNull(baselineFn, "baselineFn");
        Objects.requireNonNull(shadowFn, "shadowFn");
        return entry -> {
            String base = String.valueOf(baselineFn.apply(entry));
            String shad = String.valueOf(shadowFn.apply(entry));
            if (Objects.equals(base, shad)) {
                return null;
            }
            return new Mismatch(base, shad, "baseline=" + base + " vs shadow=" + shad);
        };
    }
}
