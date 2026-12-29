package io.github.khopland.tidemark;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.Semaphore;
import java.util.function.Function;

import org.jspecify.annotations.Nullable;

/**
 * Executes asynchronous I/O transformation steps across Java 25 virtual threads while preserving
 * strict per-key ordering (when {@code keyFn} is configured) and original page order.
 *
 * <p>Always runs <em>before</em> opening any Postgres transaction so external I/O never holds a
 * database connection.
 */
final class LaneExecutor {

    private LaneExecutor() {}

    @SuppressWarnings("unchecked")
    static List<Entry<Object>> run(
        List<Entry<Object>> entries,
        List<FeedSpec.AsyncStep> steps,
        @Nullable Function<Entry<Object>, @Nullable String> keyFn,
        int parallelLanes
    ) throws Exception {
        if (entries.isEmpty() || steps.isEmpty()) {
            return entries;
        }
        List<Entry<Object>> current = entries;
        for (FeedSpec.AsyncStep step : steps) {
            int lanes = Math.min(current.size(), Math.max(step.concurrency(), parallelLanes));
            if (lanes <= 1) {
                current = runSequential(current, step.transform());
            } else if (keyFn != null) {
                current = runKeySharded(current, step.transform(), keyFn, lanes, step.concurrency());
            } else {
                current = runUnkeyed(current, step.transform(), step.concurrency());
            }
        }
        return current;
    }

    private static List<Entry<Object>> runSequential(
        List<Entry<Object>> entries,
        FeedSpec.AsyncTransform<Object, Object> transform
    ) throws Exception {
        List<Entry<Object>> out = new ArrayList<>(entries.size());
        for (Entry<Object> entry : entries) {
            out.add(entry.withValue(transform.apply(entry)));
        }
        return out;
    }

    private static List<Entry<Object>> runKeySharded(
        List<Entry<Object>> entries,
        FeedSpec.AsyncTransform<Object, Object> transform,
        Function<Entry<Object>, @Nullable String> keyFn,
        int laneCount,
        int maxConcurrent
    ) throws Exception {
        Map<Integer, List<Integer>> lanes = new TreeMap<>();
        int rr = 0;
        for (int i = 0; i < entries.size(); i++) {
            String key = keyFn.apply(entries.get(i));
            int lane = key != null ? Math.floorMod(key.hashCode(), laneCount) : (rr++ % laneCount);
            lanes.computeIfAbsent(lane, _ -> new ArrayList<>()).add(i);
        }
        @SuppressWarnings("unchecked")
        Entry<Object>[] results = (Entry<Object>[]) new Entry<?>[entries.size()];
        Semaphore permits = new Semaphore(maxConcurrent);
        try (ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor()) {
            List<Future<?>> futures = new ArrayList<>(lanes.size());
            for (List<Integer> indices : lanes.values()) {
                futures.add(executor.submit(() -> {
                    for (int idx : indices) {
                        permits.acquire();
                        try {
                            Entry<Object> entry = entries.get(idx);
                            results[idx] = entry.withValue(transform.apply(entry));
                        } finally {
                            permits.release();
                        }
                    }
                    return null;
                }));
            }
            awaitAll(futures);
        }
        return List.of(results);
    }

    private static List<Entry<Object>> runUnkeyed(
        List<Entry<Object>> entries,
        FeedSpec.AsyncTransform<Object, Object> transform,
        int maxConcurrent
    ) throws Exception {
        @SuppressWarnings("unchecked")
        Entry<Object>[] results = (Entry<Object>[]) new Entry<?>[entries.size()];
        Semaphore permits = new Semaphore(maxConcurrent);
        try (ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor()) {
            List<Future<?>> futures = new ArrayList<>(entries.size());
            for (int i = 0; i < entries.size(); i++) {
                final int idx = i;
                futures.add(executor.submit(() -> {
                    permits.acquire();
                    try {
                        Entry<Object> entry = entries.get(idx);
                        results[idx] = entry.withValue(transform.apply(entry));
                    } finally {
                        permits.release();
                    }
                    return null;
                }));
            }
            awaitAll(futures);
        }
        return List.of(results);
    }

    private static void awaitAll(List<Future<?>> futures) throws Exception {
        for (Future<?> future : futures) {
            try {
                future.get();
            } catch (ExecutionException e) {
                cancelAll(futures);
                Throwable cause = e.getCause();
                if (cause instanceof Exception ex) {
                    throw ex;
                }
                if (cause instanceof Error err) {
                    throw err;
                }
                throw new FeedException("Async pipeline stage failed", cause);
            } catch (InterruptedException e) {
                cancelAll(futures);
                Thread.currentThread().interrupt();
                throw e;
            }
        }
    }

    private static void cancelAll(List<Future<?>> futures) {
        for (Future<?> future : futures) {
            future.cancel(true);
        }
    }
}
