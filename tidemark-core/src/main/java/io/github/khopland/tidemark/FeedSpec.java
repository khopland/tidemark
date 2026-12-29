package io.github.khopland.tidemark;

import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.function.BiPredicate;
import java.util.function.BinaryOperator;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.Predicate;

import io.github.khopland.tidemark.source.AckSource;
import io.github.khopland.tidemark.source.CursorSource;
import io.github.khopland.tidemark.source.FeedSource;
import io.github.khopland.tidemark.source.LiveSource;

import org.jspecify.annotations.Nullable;

/**
 * Immutable declarative specification for a Tidemark 2.0 feed pipeline.
 *
 * <pre>{@code
 * FeedSpec<Order> orders = FeedSpec.named("orders")
 *     .from(HttpApiSource.of("https://api.example.com/orders"))
 *     .filter(e -> e.value().active())
 *     .dedupBy(e -> e.value().id())
 *     .coalesceBy(e -> e.value().id(), (prev, next) -> next)
 *     .keyBy(e -> e.value().customerId())
 *     .parallelLanes(16)
 *     .onEntry((entry, ctx) -> {
 *         ctx.update("INSERT INTO orders (id) VALUES (?) ON CONFLICT DO NOTHING", entry.value().id());
 *         return Outcome.ok();
 *     });
 * }</pre>
 *
 * @param <E> entry value type
 */
public final class FeedSpec<E> {

    /** Batch-aware page filter evaluated before deduplication and coalescing. */
    @FunctionalInterface
    public interface PageFilter<E> {
        List<Entry<E>> filter(List<Entry<E>> entries) throws Exception;
    }

    /** Handles a single entry inside the commit transaction, returning an explicit {@link Outcome}. */
    @FunctionalInterface
    public interface EntryHandler<E> {
        Outcome handle(Entry<E> entry, FeedContext ctx) throws Exception;
    }

    /** Convenience handler returning void (treated as {@link Outcome#ok()}). */
    @FunctionalInterface
    public interface VoidEntryHandler<E> {
        void handle(Entry<E> entry, FeedContext ctx) throws Exception;
    }

    /** Handles a whole page inside the commit transaction, returning an explicit {@link Outcome}. */
    @FunctionalInterface
    public interface PageHandler<E> {
        Outcome handle(List<Entry<E>> entries, FeedContext ctx) throws Exception;
    }

    /** Convenience page handler returning void (treated as {@link Outcome#ok()}). */
    @FunctionalInterface
    public interface VoidPageHandler<E> {
        void handle(List<Entry<E>> entries, FeedContext ctx) throws Exception;
    }

    /** Asynchronous I/O enrichment/mapping stage executed outside any DB transaction on virtual threads. */
    @FunctionalInterface
    public interface AsyncTransform<E, T> {
        T apply(Entry<E> entry) throws Exception;
    }

    /** Handles a dead-lettered entry inside the commit transaction after its savepoint rolls back. */
    @FunctionalInterface
    public interface DeadLetterHandler<E> {
        void onDeadLetter(Entry<E> entry, Exception error, FeedContext ctx) throws Exception;
    }

    /** Cluster-wide token-bucket rate limit enforced in Postgres across all nodes. */
    public record RateLimit(int permits, Duration period) {
        public RateLimit {
            if (permits < 1) {
                throw new IllegalArgumentException("permits must be >= 1, not " + permits);
            }
            Objects.requireNonNull(period, "period");
            if (!period.isPositive()) {
                throw new IllegalArgumentException("period must be > 0, not " + period);
            }
        }
    }

    /** Intra-page coalescing configuration collapsing multiple entries with the same key. */
    record Coalescer<E>(Function<Entry<E>, @Nullable String> keyFn, BinaryOperator<Entry<E>> reducer) {}

    /** Async enrichment step executed outside the DB transaction before the handler runs. */
    record AsyncStep(int concurrency, AsyncTransform<Object, Object> transform) {}

    /** Automated shadow/canary configuration. */
    record ShadowConfig<E>(String baselineFeed, boolean dryRunRollback, @Nullable ShadowComparator<E> comparator) {}

    private final String name;
    private final FeedSource source;
    private final FeedDirection direction;
    private final @Nullable PageFilter<E> pageFilter;
    private final @Nullable Function<Entry<E>, @Nullable String> dedupKeyFn;
    private final @Nullable Coalescer<E> coalescer;
    private final @Nullable Predicate<Entry<E>> stopWhenFn;
    private final @Nullable Function<Entry<E>, @Nullable String> keyFn;
    private final int parallelLanes;
    private final List<AsyncStep> asyncSteps;
    private final @Nullable RateLimit rateLimit;
    private final ErrorClassifier errorClassifier;
    private final @Nullable EntryHandler<E> entryHandler;
    private final @Nullable PageHandler<E> pageHandler;
    private final @Nullable DeadLetterHandler<E> deadLetterHandler;
    private final BiPredicate<Exception, Integer> stopOnError;
    private final Consumer<String> onReset;
    private final Set<String> upstreamFeeds;
    private final List<Consumer<FeedOptions.Builder>> optionConfigurers;
    private final @Nullable ShadowConfig<E> shadowConfig;

    private FeedSpec(
        String name,
        FeedSource source,
        FeedDirection direction,
        @Nullable PageFilter<E> pageFilter,
        @Nullable Function<Entry<E>, @Nullable String> dedupKeyFn,
        @Nullable Coalescer<E> coalescer,
        @Nullable Predicate<Entry<E>> stopWhenFn,
        @Nullable Function<Entry<E>, @Nullable String> keyFn,
        int parallelLanes,
        List<AsyncStep> asyncSteps,
        @Nullable RateLimit rateLimit,
        ErrorClassifier errorClassifier,
        @Nullable EntryHandler<E> entryHandler,
        @Nullable PageHandler<E> pageHandler,
        @Nullable DeadLetterHandler<E> deadLetterHandler,
        BiPredicate<Exception, Integer> stopOnError,
        Consumer<String> onReset,
        Set<String> upstreamFeeds,
        List<Consumer<FeedOptions.Builder>> optionConfigurers,
        @Nullable ShadowConfig<E> shadowConfig
    ) {
        this.name = Feed.checkName(Objects.requireNonNull(name, "name"), "FeedSpec");
        this.source = Objects.requireNonNull(source, "source");
        this.direction = Objects.requireNonNull(direction, "direction");
        this.pageFilter = pageFilter;
        this.dedupKeyFn = dedupKeyFn;
        this.coalescer = coalescer;
        this.stopWhenFn = stopWhenFn;
        this.keyFn = keyFn;
        if (parallelLanes < 1) {
            throw new IllegalArgumentException("parallelLanes must be >= 1, not " + parallelLanes);
        }
        this.parallelLanes = parallelLanes;
        this.asyncSteps = List.copyOf(asyncSteps);
        this.rateLimit = rateLimit;
        this.errorClassifier = Objects.requireNonNull(errorClassifier, "errorClassifier");
        this.entryHandler = entryHandler;
        this.pageHandler = pageHandler;
        this.deadLetterHandler = deadLetterHandler;
        this.stopOnError = Objects.requireNonNull(stopOnError, "stopOnError");
        this.onReset = Objects.requireNonNull(onReset, "onReset");
        this.upstreamFeeds = Set.copyOf(upstreamFeeds);
        this.optionConfigurers = List.copyOf(optionConfigurers);
        this.shadowConfig = shadowConfig;
    }

    /** Starts building a {@link FeedSpec} with an explicit persisted name. */
    public static Named named(String name) {
        return new Named(Feed.checkName(Objects.requireNonNull(name, "name"), "FeedSpec.named"));
    }

    /** Starts building a {@link FeedSpec} whose name is derived from {@code owner} (respecting {@link FeedName}). */
    public static Named of(Class<?> owner) {
        return new Named(Feed.checkName(Names.of(Objects.requireNonNull(owner, "owner"), FeedDefinition.class), owner.getName()));
    }

    /** Intermediate step after naming a feed, before binding its source. */
    public static final class Named {
        private final String name;

        private Named(String name) {
            this.name = name;
        }

        public <E> FeedSpec<E> from(CursorSource<E, ?> source) {
            return create(source);
        }

        public <E> FeedSpec<E> from(AckSource<E, ?> source) {
            return create(source);
        }

        public <E> FeedSpec<E> from(LiveSource<E> source) {
            return create(source);
        }

        /**
         * Consumes a local {@link PublishedFeed} directly from {@code tidemark.feed_event} in the
         * same Postgres database (starting at {@link StartAt#OLDEST}), turning the published feed
         * into a durable multi-consumer topic with automatic DAG upstream lineage and instant wakeups.
         */
        public <E> FeedSpec<FeedEvent<E>> fromPublished(Class<? extends PublishedFeed<E>> publishedFeed) {
            return fromPublished(publishedFeed, StartAt.OLDEST);
        }

        /**
         * Consumes a local {@link PublishedFeed} directly from {@code tidemark.feed_event},
         * starting at {@code startAt} ({@link StartAt#OLDEST} or {@link StartAt#LATEST}).
         */
        public <E> FeedSpec<FeedEvent<E>> fromPublished(Class<? extends PublishedFeed<E>> publishedFeed, StartAt startAt) {
            PublishedTopicSource<E> topic = new PublishedTopicSource<>(publishedFeed, startAt);
            return this.<FeedEvent<E>>create(topic).upstream(topic.publishedName());
        }

        /** Binds a raw {@link FeedSource} when its concrete subtype is erased. */
        public <E> FeedSpec<E> fromSource(FeedSource source) {
            return create(source);
        }

        private <E> FeedSpec<E> create(FeedSource source) {
            return new FeedSpec<>(
                name, source, FeedDirection.FORWARD,
                null, null, null, null, null, 1, List.of(), null,
                ErrorClassifier.defaults(), null, null, null,
                (_, _) -> false, _ -> {}, Set.of(), List.of(), null
            );
        }
    }

    // -------------------------------------------------------------------------
    // Fluent immutable transformations
    // -------------------------------------------------------------------------

    public FeedSpec<E> direction(FeedDirection direction) {
        return new FeedSpec<>(name, source, direction, pageFilter, dedupKeyFn, coalescer, stopWhenFn, keyFn,
            parallelLanes, asyncSteps, rateLimit, errorClassifier, entryHandler, pageHandler, deadLetterHandler,
            stopOnError, onReset, upstreamFeeds, optionConfigurers, shadowConfig);
    }

    /** Filters entries in memory before deduplication and database work. Composes with prior filters. */
    public FeedSpec<E> filter(Predicate<Entry<E>> predicate) {
        Objects.requireNonNull(predicate, "predicate");
        PageFilter<E> next = entries -> {
            List<Entry<E>> out = new ArrayList<>(entries.size());
            for (Entry<E> entry : entries) {
                if (predicate.test(entry)) {
                    out.add(entry);
                }
            }
            return out;
        };
        return filterPage(next);
    }

    /** Batch-aware page filter. Composes with prior filters in declaration order. */
    public FeedSpec<E> filterPage(PageFilter<E> filter) {
        Objects.requireNonNull(filter, "filter");
        PageFilter<E> prior = this.pageFilter;
        PageFilter<E> combined = prior == null ? filter : entries -> {
            List<Entry<E>> first = prior.filter(entries);
            return first.isEmpty() ? first : filter.filter(first);
        };
        return new FeedSpec<>(name, source, direction, combined, dedupKeyFn, coalescer, stopWhenFn, keyFn,
            parallelLanes, asyncSteps, rateLimit, errorClassifier, entryHandler, pageHandler, deadLetterHandler,
            stopOnError, onReset, upstreamFeeds, optionConfigurers, shadowConfig);
    }

    /** Enables deduplication keyed by {@code keyFn}. Returning null bypasses dedup for that entry. */
    public FeedSpec<E> dedupBy(Function<Entry<E>, @Nullable String> keyFn) {
        Objects.requireNonNull(keyFn, "keyFn");
        return new FeedSpec<>(name, source, direction, pageFilter, keyFn, coalescer, stopWhenFn, this.keyFn,
            parallelLanes, asyncSteps, rateLimit, errorClassifier, entryHandler, pageHandler, deadLetterHandler,
            stopOnError, onReset, upstreamFeeds, optionConfigurers, shadowConfig);
    }

    /**
     * Collapses multiple entries sharing the same non-null key within a single page into one entry
     * using {@code reducer}, preserving the position of the latest matching entry.
     */
    public FeedSpec<E> coalesceBy(Function<Entry<E>, @Nullable String> keyFn, BinaryOperator<Entry<E>> reducer) {
        Objects.requireNonNull(keyFn, "keyFn");
        Objects.requireNonNull(reducer, "reducer");
        return new FeedSpec<>(name, source, direction, pageFilter, dedupKeyFn, new Coalescer<>(keyFn, reducer),
            stopWhenFn, this.keyFn, parallelLanes, asyncSteps, rateLimit, errorClassifier, entryHandler, pageHandler,
            deadLetterHandler, stopOnError, onReset, upstreamFeeds, optionConfigurers, shadowConfig);
    }

    /** Ends the current pass at the first entry matching {@code predicate} (cursor-backed feeds only). */
    public FeedSpec<E> stopWhen(Predicate<Entry<E>> predicate) {
        Objects.requireNonNull(predicate, "predicate");
        return new FeedSpec<>(name, source, direction, pageFilter, dedupKeyFn, coalescer, predicate, keyFn,
            parallelLanes, asyncSteps, rateLimit, errorClassifier, entryHandler, pageHandler, deadLetterHandler,
            stopOnError, onReset, upstreamFeeds, optionConfigurers, shadowConfig);
    }

    /**
     * Assigns a sharding key for {@link #parallelLanes(int)} execution so entries with the same key
     * always run sequentially in arrival order while distinct keys execute concurrently on virtual threads.
     */
    public FeedSpec<E> keyBy(Function<Entry<E>, @Nullable String> keyFn) {
        Objects.requireNonNull(keyFn, "keyFn");
        return new FeedSpec<>(name, source, direction, pageFilter, dedupKeyFn, coalescer, stopWhenFn, keyFn,
            parallelLanes, asyncSteps, rateLimit, errorClassifier, entryHandler, pageHandler, deadLetterHandler,
            stopOnError, onReset, upstreamFeeds, optionConfigurers, shadowConfig);
    }

    /**
     * Number of key-sharded virtual lanes used to run async enrichment stages concurrently within a single
     * partition (default 1). Pair with {@link #keyBy(Function)} to guarantee strict per-key ordering.
     */
    public FeedSpec<E> parallelLanes(int lanes) {
        return new FeedSpec<>(name, source, direction, pageFilter, dedupKeyFn, coalescer, stopWhenFn, keyFn,
            lanes, asyncSteps, rateLimit, errorClassifier, entryHandler, pageHandler, deadLetterHandler,
            stopOnError, onReset, upstreamFeeds, optionConfigurers, shadowConfig);
    }

    /**
     * Runs an asynchronous I/O transformation (such as an HTTP enrichment call) across up to
     * {@code concurrency} virtual threads <em>before</em> opening any database transaction,
     * preserving strict per-key order when {@link #keyBy(Function)} is set.
     */
    @SuppressWarnings("unchecked")
    public <T> FeedSpec<T> mapAsync(int concurrency, AsyncTransform<E, T> transform) {
        if (concurrency < 1) {
            throw new IllegalArgumentException("concurrency must be >= 1, not " + concurrency);
        }
        Objects.requireNonNull(transform, "transform");
        List<AsyncStep> nextSteps = new ArrayList<>(asyncSteps);
        nextSteps.add(new AsyncStep(concurrency, (AsyncTransform<Object, Object>) transform));
        return new FeedSpec<>(name, source, direction, (PageFilter<T>) pageFilter,
            (Function<Entry<T>, @Nullable String>) (Function<?, ?>) dedupKeyFn,
            (Coalescer<T>) coalescer,
            (Predicate<Entry<T>>) (Predicate<?>) stopWhenFn,
            (Function<Entry<T>, @Nullable String>) (Function<?, ?>) keyFn,
            Math.max(parallelLanes, concurrency), nextSteps, rateLimit, errorClassifier,
            null, null, null, stopOnError, onReset, upstreamFeeds, optionConfigurers, null);
    }

    /** Limits polls across the entire cluster to {@code permits} per {@code period} using Postgres token-bucket state. */
    public FeedSpec<E> clusterRateLimit(int permits, Duration period) {
        return new FeedSpec<>(name, source, direction, pageFilter, dedupKeyFn, coalescer, stopWhenFn, keyFn,
            parallelLanes, asyncSteps, new RateLimit(permits, period), errorClassifier, entryHandler, pageHandler,
            deadLetterHandler, stopOnError, onReset, upstreamFeeds, optionConfigurers, shadowConfig);
    }

    /** Customizes how exceptions are classified into transient retries vs. permanent poison entries. */
    public FeedSpec<E> classifyErrors(ErrorClassifier classifier) {
        return new FeedSpec<>(name, source, direction, pageFilter, dedupKeyFn, coalescer, stopWhenFn, keyFn,
            parallelLanes, asyncSteps, rateLimit, Objects.requireNonNull(classifier, "classifier"),
            entryHandler, pageHandler, deadLetterHandler, stopOnError, onReset, upstreamFeeds, optionConfigurers, shadowConfig);
    }

    /** Sets the per-entry handler returning an explicit {@link Outcome}. */
    public FeedSpec<E> onEntry(EntryHandler<E> handler) {
        Objects.requireNonNull(handler, "handler");
        return new FeedSpec<>(name, source, direction, pageFilter, dedupKeyFn, coalescer, stopWhenFn, keyFn,
            parallelLanes, asyncSteps, rateLimit, errorClassifier, handler, null, deadLetterHandler,
            stopOnError, onReset, upstreamFeeds, optionConfigurers, shadowConfig);
    }

    /** Convenience per-entry handler for side effects that always return {@link Outcome#ok()}. */
    public FeedSpec<E> forEach(VoidEntryHandler<E> handler) {
        Objects.requireNonNull(handler, "handler");
        return onEntry((entry, ctx) -> {
            handler.handle(entry, ctx);
            return Outcome.ok();
        });
    }

    /** Sets the batch page handler returning an explicit {@link Outcome}. */
    public FeedSpec<E> onPage(PageHandler<E> handler) {
        Objects.requireNonNull(handler, "handler");
        return new FeedSpec<>(name, source, direction, pageFilter, dedupKeyFn, coalescer, stopWhenFn, keyFn,
            parallelLanes, asyncSteps, rateLimit, errorClassifier, null, handler, deadLetterHandler,
            stopOnError, onReset, upstreamFeeds, optionConfigurers, shadowConfig);
    }

    /** Convenience batch page handler returning void (treated as {@link Outcome#ok()}). */
    public FeedSpec<E> forEachPage(VoidPageHandler<E> handler) {
        Objects.requireNonNull(handler, "handler");
        return onPage((entries, ctx) -> {
            handler.handle(entries, ctx);
            return Outcome.ok();
        });
    }

    /** Callback invoked inside the commit transaction when a poison entry is dead-lettered. */
    public FeedSpec<E> onDeadLetter(DeadLetterHandler<E> handler) {
        Objects.requireNonNull(handler, "handler");
        return new FeedSpec<>(name, source, direction, pageFilter, dedupKeyFn, coalescer, stopWhenFn, keyFn,
            parallelLanes, asyncSteps, rateLimit, errorClassifier, entryHandler, pageHandler, handler,
            stopOnError, onReset, upstreamFeeds, optionConfigurers, shadowConfig);
    }

    /** Fatal-error predicate; returning true pauses the failing partition instead of retrying. */
    public FeedSpec<E> stopOnError(BiPredicate<Exception, Integer> predicate) {
        Objects.requireNonNull(predicate, "predicate");
        return new FeedSpec<>(name, source, direction, pageFilter, dedupKeyFn, coalescer, stopWhenFn, keyFn,
            parallelLanes, asyncSteps, rateLimit, errorClassifier, entryHandler, pageHandler, deadLetterHandler,
            predicate, onReset, upstreamFeeds, optionConfigurers, shadowConfig);
    }

    /** Callback invoked for each partition when {@link FeedClient#reset()} runs. */
    public FeedSpec<E> onReset(Consumer<String> callback) {
        Objects.requireNonNull(callback, "callback");
        return new FeedSpec<>(name, source, direction, pageFilter, dedupKeyFn, coalescer, stopWhenFn, keyFn,
            parallelLanes, asyncSteps, rateLimit, errorClassifier, entryHandler, pageHandler, deadLetterHandler,
            stopOnError, callback, upstreamFeeds, optionConfigurers, shadowConfig);
    }

    /** Declares upstream feed names for automatic DAG topology &amp; lineage in Studio and tracing. */
    public FeedSpec<E> upstream(String... feedNames) {
        Set<String> merged = new LinkedHashSet<>(upstreamFeeds);
        for (String up : Objects.requireNonNull(feedNames, "feedNames")) {
            merged.add(Feed.checkName(up, "upstream"));
        }
        return new FeedSpec<>(name, source, direction, pageFilter, dedupKeyFn, coalescer, stopWhenFn, keyFn,
            parallelLanes, asyncSteps, rateLimit, errorClassifier, entryHandler, pageHandler, deadLetterHandler,
            stopOnError, onReset, merged, optionConfigurers, shadowConfig);
    }

    /** Synchronous entry transformation stage executed before the handler runs. */
    public <T> FeedSpec<T> map(Function<Entry<E>, T> mapper) {
        Objects.requireNonNull(mapper, "mapper");
        return mapAsync(1, mapper::apply);
    }

    /** Configures {@link FeedOptions} for this feed (multiple calls compose in order). */
    public FeedSpec<E> options(Consumer<FeedOptions.Builder> configurer) {
        Objects.requireNonNull(configurer, "configurer");
        List<Consumer<FeedOptions.Builder>> next = new ArrayList<>(optionConfigurers);
        next.add(configurer);
        return new FeedSpec<>(name, source, direction, pageFilter, dedupKeyFn, coalescer, stopWhenFn, keyFn,
            parallelLanes, asyncSteps, rateLimit, errorClassifier, entryHandler, pageHandler, deadLetterHandler,
            stopOnError, onReset, upstreamFeeds, next, shadowConfig);
    }

    /** Shortcut for {@code options(o -> o.pageSize(pageSize))}. */
    public FeedSpec<E> pageSize(int pageSize) {
        return options(o -> o.pageSize(pageSize));
    }

    /** Shortcut for {@code options(o -> o.pollInterval(pollInterval))}. */
    public FeedSpec<E> pollInterval(Duration pollInterval) {
        return options(o -> o.pollInterval(pollInterval));
    }

    /** Shortcut for {@code options(o -> o.concurrency(concurrency))}. */
    public FeedSpec<E> concurrency(int concurrency) {
        return options(o -> o.concurrency(concurrency));
    }

    /** Shortcut for {@code options(o -> o.poisonPolicy(poisonPolicy))}. */
    public FeedSpec<E> poisonPolicy(PoisonPolicy poisonPolicy) {
        return options(o -> o.poisonPolicy(poisonPolicy));
    }

    /** Shortcut for {@code options(o -> o.startPaused(startPaused))}. */
    public FeedSpec<E> startPaused(boolean startPaused) {
        return options(o -> o.startPaused(startPaused));
    }

    /** Shortcut for {@code options(o -> o.dedupRetention(retention))}. */
    public FeedSpec<E> dedupRetention(Duration retention) {
        return options(o -> o.dedupRetention(retention));
    }

    /** Shortcut for {@code options(o -> o.dedupScope(scope))}. */
    public FeedSpec<E> dedupScope(DedupScope scope) {
        return options(o -> o.dedupScope(scope));
    }

    /** Shortcut for {@code options(o -> o.maxConsecutiveFailures(max))}. */
    public FeedSpec<E> maxConsecutiveFailures(int max) {
        return options(o -> o.maxConsecutiveFailures(max));
    }

    /**
     * Marks this feed as an automated shadow/canary of {@code baselineFeed} with savepoint dry-run
     * rollback enabled by default (SQL runs and validates constraints, then rolls back before the
     * shadow cursor advances).
     */
    public FeedSpec<E> shadowOf(String baselineFeed) {
        return shadowOf(baselineFeed, null);
    }

    /**
     * Marks this feed as an automated shadow/canary of {@code baselineFeed}, comparing each entry
     * with {@code comparator} and recording any divergences in {@code tidemark.feed_shadow_diff}.
     */
    public FeedSpec<E> shadowOf(String baselineFeed, @Nullable ShadowComparator<E> comparator) {
        String baseline = Feed.checkName(Objects.requireNonNull(baselineFeed, "baselineFeed"), "shadowOf");
        Set<String> merged = new LinkedHashSet<>(upstreamFeeds);
        merged.add(baseline);
        boolean rollback = shadowConfig == null || shadowConfig.dryRunRollback();
        return new FeedSpec<>(name, source, direction, pageFilter, dedupKeyFn, coalescer, stopWhenFn, keyFn,
            parallelLanes, asyncSteps, rateLimit, errorClassifier, entryHandler, pageHandler, deadLetterHandler,
            stopOnError, onReset, merged, optionConfigurers, new ShadowConfig<>(baseline, rollback, comparator));
    }

    /**
     * Controls whether a {@link #shadowOf shadow feed} rolls back its handler's SQL via a savepoint
     * before advancing its shadow cursor (default {@code true} for shadow feeds).
     */
    public FeedSpec<E> dryRunRollback(boolean dryRunRollback) {
        if (shadowConfig == null) {
            throw new IllegalStateException("Call shadowOf(baselineFeed) before dryRunRollback(...)");
        }
        return new FeedSpec<>(name, source, direction, pageFilter, dedupKeyFn, coalescer, stopWhenFn, keyFn,
            parallelLanes, asyncSteps, rateLimit, errorClassifier, entryHandler, pageHandler, deadLetterHandler,
            stopOnError, onReset, upstreamFeeds, optionConfigurers,
            new ShadowConfig<>(shadowConfig.baselineFeed(), dryRunRollback, shadowConfig.comparator()));
    }

    /** Shortcut for {@code options(o -> o.retryBackoff(first, max))}. */
    public FeedSpec<E> retryBackoff(Duration first, Duration max) {
        return options(o -> o.retryBackoff(first, max));
    }

    // -------------------------------------------------------------------------
    // Package-private & public accessors
    // -------------------------------------------------------------------------

    public String name() { return name; }
    public FeedSource source() { return source; }
    public FeedDirection direction() { return direction; }
    public int parallelLanes() { return parallelLanes; }
    public @Nullable RateLimit rateLimit() { return rateLimit; }
    public ErrorClassifier errorClassifier() { return errorClassifier; }
    public Set<String> upstreamFeeds() { return upstreamFeeds; }

    @Nullable PageFilter<E> pageFilter() { return pageFilter; }
    @Nullable Function<Entry<E>, @Nullable String> dedupKeyFn() { return dedupKeyFn; }
    @Nullable Coalescer<E> coalescer() { return coalescer; }
    @Nullable Predicate<Entry<E>> stopWhenFn() { return stopWhenFn; }
    @Nullable Function<Entry<E>, @Nullable String> keyFn() { return keyFn; }
    List<AsyncStep> asyncSteps() { return asyncSteps; }
    @Nullable EntryHandler<E> entryHandler() { return entryHandler; }
    @Nullable PageHandler<E> pageHandler() { return pageHandler; }
    @Nullable DeadLetterHandler<E> deadLetterHandler() { return deadLetterHandler; }
    BiPredicate<Exception, Integer> stopOnErrorFn() { return stopOnError; }
    Consumer<String> onResetFn() { return onReset; }
    List<Consumer<FeedOptions.Builder>> optionConfigurers() { return optionConfigurers; }
    @Nullable ShadowConfig<E> shadowConfig() { return shadowConfig; }

    boolean hasHandler() {
        return entryHandler != null || pageHandler != null;
    }
}
