package io.github.khopland.tidemark;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

import io.github.khopland.tidemark.source.AckSource;
import io.github.khopland.tidemark.source.Bounded;
import io.github.khopland.tidemark.source.CursorCodec;
import io.github.khopland.tidemark.source.CursorSource;
import io.github.khopland.tidemark.source.FeedSource;
import io.github.khopland.tidemark.source.Lag;
import io.github.khopland.tidemark.source.LiveBridge;
import io.github.khopland.tidemark.source.LiveSource;
import io.github.khopland.tidemark.source.Page;
import io.github.khopland.tidemark.source.ReverseCursorSource;
import io.github.khopland.tidemark.source.SeeksToLatest;
import io.github.khopland.tidemark.source.Splittable;
import io.github.khopland.tidemark.source.TimeSeekable;

import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * A {@link FeedSpec} registered on {@link Feeds}, with its {@link FeedOptions} resolved.
 *
 * @param <E> feed entry value type
 */
public final class Feed<E> {

    public static final int MAX_NAME_LENGTH = 64;
    public static final int MAX_PARTITION_LENGTH = 120;

    /** Bound while a handler runs, with the name of its feed. */
    static final ScopedValue<String> HANDLING = ScopedValue.newInstance();
    private static final Pattern NAME_PATTERN = Pattern.compile("[a-z0-9][a-z0-9_-]{0," + (MAX_NAME_LENGTH - 1) + "}");
    private static final Duration DEDUP_REFRESH = Duration.ofDays(1);
    /** How long a status waits for the sources to say how far behind the feeds are, and how many it asks at once. */
    static final Duration LAG_TIMEOUT = Duration.ofSeconds(5);
    private static final int LAG_READERS = 4;
    private static final Logger log = LoggerFactory.getLogger(Feed.class);

    private final String name;
    private final FeedSpec<E> spec;
    private final boolean relay;
    private final FeedSource source;
    private final FeedOptions options;
    private final FeedDirection direction;
    private final @Nullable AimdController aimd;
    private volatile @Nullable Set<String> partitions;
    private volatile @Nullable Failure unlisted;

    /** @param at as {@link System#nanoTime()} */
    private record Failure(long at, String error) {}

    /** The source has never told its partitions, for so long and because of this. Nothing in the database says so. */
    record Unlisted(Duration lasted, String error) {}

    @SuppressWarnings("unchecked")
    Feed(String name, FeedSpec<E> spec, FeedOptions options, boolean relay) {
        this.name = name;
        this.spec = spec;
        this.relay = relay;
        this.options = options;
        this.aimd = spec.backpressure() instanceof Backpressure.Aimd a ? new AimdController(a, options.pageSize()) : null;
        FeedSource declared = Objects.requireNonNull(spec.source(), "Feed '" + name + "' has null source");
        this.source = declared instanceof LiveSource<?> live ? LiveBridge.of((LiveSource<E>) live) : declared;
        this.direction = Objects.requireNonNull(spec.direction(), "Feed '" + name + "' has null direction");
        if (!acknowledged() && !(source instanceof CursorSource<?, ?>)) {
            throw new IllegalArgumentException("Feed '" + name + "' source must implement CursorSource, AckSource, or LiveSource: "
                + source.getClass().getName());
        }
        check(direction == FeedDirection.FORWARD || !acknowledged(), "reads an AckSource and only supports FeedDirection.FORWARD");
        check(!direction.startsBackward() || source.supports(ReverseCursorSource.class),
            "requires a ReverseCursorSource for direction " + direction);
        check(spec.startAt() != StartAt.LATEST || acknowledged() || source.supports(SeeksToLatest.class),
            "uses StartAt.LATEST without SeeksToLatest");
        check(options.poisonPolicy() != PoisonPolicy.DEAD_LETTER || !isRelay(), "is a sink relay, which can't dead-letter an entry");
        check(spec.stopWhenFn() == null || !acknowledged(), "reads an AckSource and does not support stopWhen");
        check(spec.commitLanes() <= 1 || spec.keyFn() != null, "uses commitLanes > 1 without keyBy(...)");
        check(spec.keyErrorPolicy() != KeyErrorPolicy.PARK_KEY || spec.keyFn() != null,
            "uses KeyErrorPolicy.PARK_KEY without keyBy(...)");
        check(spec.keyErrorPolicy() != KeyErrorPolicy.PARK_KEY || !acknowledged(),
            "reads an AckSource and does not support KeyErrorPolicy.PARK_KEY");
        check(spec.hasHandler(), "must configure onEntry(...), forEach(...), onPage(...), forEachPage(...), to(...), or route(...)");
    }

    private void check(boolean ok, String problem) {
        if (!ok) {
            throw new IllegalStateException("Feed '" + name + "' " + problem);
        }
    }

    static String checkName(String name, Object from) {
        if (!NAME_PATTERN.matcher(name).matches()) {
            throw new IllegalArgumentException("Feed name must match " + NAME_PATTERN + ", not '" + name + "' (from " + from + ")");
        }
        return name;
    }

    static String checkPartition(String partition) {
        if (Objects.requireNonNull(partition, "partition").isBlank() || partition.length() > MAX_PARTITION_LENGTH) {
            throw new IllegalArgumentException(
                "Partition name must be 1.." + MAX_PARTITION_LENGTH + " non-blank characters, not '" + partition + "'");
        }
        if (partition.startsWith(Feeds.REPLAY_LANE_PREFIX)) {
            throw new IllegalArgumentException("Partition name cannot start with '" + Feeds.REPLAY_LANE_PREFIX
                + "' (reserved for replays): '" + partition + "'");
        }
        return partition;
    }

    public String name() {
        return name;
    }

    public FeedSpec<E> spec() {
        return spec;
    }

    public FeedSource source() {
        return source;
    }

    public FeedOptions options() {
        return options;
    }

    public FeedDirection direction() {
        return direction;
    }

    public Set<String> upstreamFeeds() {
        return spec.upstreamFeeds();
    }

    public Priority priority() {
        return spec.priority();
    }

    public int effectivePageSize() {
        return aimd != null ? aimd.pageSize() : options.pageSize();
    }

    void recordPageSuccess(long durationNanos, int rawEntries) {
        if (aimd != null) {
            aimd.recordSuccess(durationNanos, rawEntries);
        }
    }

    void recordPageFailure() {
        if (aimd != null) {
            aimd.recordFailure();
        }
    }

    public int commitLanes() {
        return spec.commitLanes();
    }

    KeyErrorPolicy keyErrorPolicy() {
        return spec.keyErrorPolicy();
    }

    boolean usesKeyedCommitLanes() {
        return spec.keyFn() != null && (spec.commitLanes() > 1 || spec.keyErrorPolicy() == KeyErrorPolicy.PARK_KEY);
    }

    @Nullable String shardKey(Entry<E> entry) {
        var keyFn = spec.keyFn();
        return keyFn != null ? keyFn.apply(entry) : null;
    }

    /** Whether a partition is read backward, given whether its first backward scan is done. */
    boolean readsBackward(boolean scanned) {
        return direction.startsBackward() && (direction != FeedDirection.BACKWARD_THEN_FORWARD || !scanned);
    }

    /** True for a feed from an {@link AckSource}, whose broker keeps the position. */
    public boolean acknowledged() {
        return source instanceof AckSource<?, ?>;
    }

    /** True if the spec configures {@link FeedSpec#dedupBy}. */
    public boolean deduplicates() {
        return spec.dedupKeyFn() != null;
    }

    boolean hasAsyncSteps() {
        return !spec.asyncSteps().isEmpty();
    }

    FeedSpec.@Nullable RateLimit rateLimit() {
        return spec.rateLimit();
    }

    ErrorClassifier errorClassifier() {
        return spec.errorClassifier();
    }

    /** True when this feed is configured as an automated shadow/canary via {@link FeedSpec#shadowOf}. */
    public boolean isShadow() {
        return spec.shadowConfig() != null;
    }

    /** Baseline feed name when this is a shadow feed, or null otherwise. */
    public @Nullable String shadowBaseline() {
        FeedSpec.ShadowConfig<E> sc = spec.shadowConfig();
        return sc != null ? sc.baselineFeed() : null;
    }

    /** True when handler SQL should roll back via savepoint while the shadow cursor advances. */
    boolean isDryRunRollback() {
        FeedSpec.ShadowConfig<E> sc = spec.shadowConfig();
        return sc != null && sc.dryRunRollback();
    }

    ShadowComparator.@Nullable Mismatch compareShadow(Entry<E> entry) throws Exception {
        FeedSpec.ShadowConfig<E> sc = spec.shadowConfig();
        if (sc == null || sc.comparator() == null) {
            return null;
        }
        return sc.comparator().compare(entry);
    }

    // -------------------------------------------------------------------------
    // Pipeline stages
    // -------------------------------------------------------------------------

    /** Wraps raw source values into typed {@link Entry} envelopes carrying metadata. */
    List<Entry<E>> wrap(FeedRow row, List<E> values) {
        if (values.isEmpty()) {
            return List.of();
        }
        boolean bounded = !acknowledged() && source.supports(Bounded.class);
        List<Entry<E>> out = new ArrayList<>(values.size());
        for (E value : values) {
            String cursor = bounded ? after(row.reads(), value) : null;
            Instant ts = value instanceof FeedEvent<?> fe ? fe.publishedAt() : null;
            Map<String, String> headers = value instanceof FeedEvent<?> fe ? fe.headers() : Map.of();
            out.add(new Entry<>(value, name, row.reads(), cursor, ts, headers, 1, row.replayId()));
        }
        return out;
    }

    @Nullable String dedupKey(Entry<E> entry) {
        Function<Entry<E>, @Nullable String> fn = spec.dedupKeyFn();
        return fn == null ? null : fn.apply(entry);
    }

    /** How long a key goes unrefreshed while its entry is still seen, or null if keys last for a run only. */
    @Nullable Duration dedupRefresh() {
        Duration half = options.dedupRetention().dividedBy(2);
        return options.dedupScope() == DedupScope.RUN ? null : half.compareTo(DEDUP_REFRESH) < 0 ? half : DEDUP_REFRESH;
    }

    /** The entries before the first that ends the pass. */
    List<E> untilStop(FeedRow row, List<E> entries) {
        var stopFn = spec.stopWhenFn();
        if (stopFn == null || entries.isEmpty()) {
            return entries;
        }
        List<Entry<E>> wrapped = wrap(row, entries);
        for (int i = 0; i < wrapped.size(); i++) {
            if (stopFn.test(wrapped.get(i))) {
                return entries.subList(0, i);
            }
        }
        return entries;
    }

    boolean shouldStopOnError(Exception error, int consecutiveFailures) {
        return (options.maxConsecutiveFailures() > 0 && consecutiveFailures >= options.maxConsecutiveFailures())
            || spec.stopOnErrorFn().test(error, consecutiveFailures);
    }

    List<Entry<E>> filter(List<Entry<E>> entries) throws Exception {
        FeedSpec.PageFilter<E> filter = spec.pageFilter();
        if (filter == null || entries.isEmpty()) {
            return entries;
        }
        return Objects.requireNonNullElse(filter.filter(List.copyOf(entries)), List.of());
    }

    /** Collapses entries sharing a non-null coalesce key within the page, keeping latest order. */
    List<Entry<E>> coalesce(List<Entry<E>> entries) {
        FeedSpec.Coalescer<E> coalescer = spec.coalescer();
        if (coalescer == null || entries.size() <= 1) {
            return entries;
        }
        LinkedHashMap<Object, Entry<E>> merged = new LinkedHashMap<>(entries.size());
        int unkeyed = 0;
        for (Entry<E> entry : entries) {
            String key = coalescer.keyFn().apply(entry);
            unkeyed++;
            Object slot = key != null ? key : Integer.valueOf(-unkeyed);
            Entry<E> existing = merged.remove(slot);
            if (existing == null) {
                merged.put(slot, entry);
            } else {
                merged.put(slot, Objects.requireNonNull(coalescer.reducer().apply(existing, entry), "coalesce reducer returned null"));
            }
        }
        return List.copyOf(merged.values());
    }

    /** Runs async enrichment steps outside any database transaction using key-sharded virtual lanes. */
    @SuppressWarnings("unchecked")
    List<Entry<E>> runAsyncSteps(List<Entry<E>> entries) throws Exception {
        if (!hasAsyncSteps() || entries.isEmpty()) {
            return entries;
        }
        List<Entry<Object>> raw = (List<Entry<Object>>) (List<?>) entries;
        Function<Entry<Object>, @Nullable String> keyFn =
            (Function<Entry<Object>, @Nullable String>) (Function<?, ?>) spec.keyFn();
        List<Entry<Object>> enriched = LaneExecutor.run(raw, spec.asyncSteps(), keyFn, spec.parallelLanes());
        return (List<Entry<E>>) (List<?>) enriched;
    }

    /**
     * Runs the feed's handler over {@code entries} inside the commit transaction.
     * Returns an {@link Outcome} (or throws on uncaught exception).
     */
    Outcome handle(List<Entry<E>> entries, FeedContext ctx) throws Exception {
        return handling(() -> {
            FeedSpec.PageHandler<E> pageHandler = spec.pageHandler();
            if (pageHandler != null) {
                return Objects.requireNonNull(pageHandler.handle(List.copyOf(entries), ctx), "onPage returned null Outcome");
            }
            FeedSpec.EntryHandler<E> entryHandler = Objects.requireNonNull(spec.entryHandler(), "entryHandler");
            boolean anyHandled = false;
            for (Entry<E> entry : entries) {
                Outcome outcome = Objects.requireNonNull(entryHandler.handle(entry, ctx), "onEntry returned null Outcome");
                if (outcome instanceof Outcome.Ok) {
                    anyHandled = true;
                } else if (outcome instanceof Outcome.Skip) {
                    // intentionally skipped
                } else {
                    return outcome;
                }
            }
            return anyHandled ? Outcome.ok() : Outcome.skip();
        });
    }

    void deadLetter(Entry<E> entry, Exception error, FeedContext ctx) throws Exception {
        FeedSpec.DeadLetterHandler<E> handler = spec.deadLetterHandler();
        if (handler != null) {
            handling(() -> {
                handler.onDeadLetter(entry, error, ctx);
                return Outcome.ok();
            });
        }
    }

    @FunctionalInterface
    private interface Handling {
        Outcome run() throws Exception;
    }

    private Outcome handling(Handling work) throws Exception {
        return ScopedValue.where(HANDLING, name).call(work::run);
    }

    void onReset(String partition) {
        spec.onResetFn().accept(partition);
    }

    FeedSpec.@Nullable ResetHandler onResetTx() {
        return spec.onResetTxFn();
    }

    /** True for the feed of a {@link FeedSink}, which relays published events. */
    boolean isRelay() {
        return relay;
    }

    // -------------------------------------------------------------------------
    // The source and its positions
    // -------------------------------------------------------------------------

    @SuppressWarnings("unchecked")
    <T> T source(Class<? super T> capability) {
        if (!source.supports(capability)) {
            throw new UnsupportedOperationException("Feed '" + name + "' " + (acknowledged()
                ? "uses an AckSource whose position is owned by the broker; it cannot be sought or replayed"
                : "does not implement " + capability.getSimpleName()));
        }
        return (T) source;
    }

    <C> CursorSource<E, C> cursorSource() {
        return source(CursorSource.class);
    }

    /** Whether the source had a partition when it was last asked, or true if it hasn't been. */
    boolean has(String partition) {
        Set<String> known = partitions;
        return known == null || known.contains(partition);
    }

    List<String> partitions() {
        try {
            List<String> found = source.partitions().stream().map(Feed::checkPartition).toList();
            partitions = Set.copyOf(found);
            unlisted = null;
            return found;
        } catch (RuntimeException e) {
            notListed(e);
            throw e;
        } catch (Throwable t) {
            notListed(t);
            throw new FeedException("Failed to list partitions for feed '" + name + "'", Failures.asException(t));
        }
    }

    private void notListed(Throwable t) {
        Failure first = unlisted;
        if (partitions == null) {
            unlisted = new Failure(first != null ? first.at() : System.nanoTime(), "Failed to list partitions: " + t);
        }
    }

    @Nullable Unlisted unlisted() {
        Failure failure = unlisted;
        return failure == null ? null : new Unlisted(Duration.ofNanos(System.nanoTime() - failure.at()), failure.error());
    }

    /** The cursor of a position; {@link Position#CURRENT} is where a partition that isn't there yet will start. */
    <C> String locate(String partition, Position position) {
        CursorSource<E, C> cursors = cursorSource();
        CursorCodec<C> codec = cursors.cursors();
        if (position instanceof Position.Cursor at) {
            codec.decode(checkLength(at.cursor()));
            return at.cursor();
        }
        try {
            return position instanceof Position.Time at ? encode(codec, this.<TimeSeekable<C>>source(TimeSeekable.class).at(partition, at.time()))
                : position.equals(Position.BEGINNING) ? encode(codec, cursors.beginning(partition))
                : position.equals(Position.LATEST) ? encode(codec, this.<SeeksToLatest<C>>source(SeeksToLatest.class).latest(partition))
                : Objects.requireNonNull(start(partition).cursor());
        } catch (UnsupportedOperationException e) {
            throw e;
        } catch (Throwable t) {
            throw new FeedException("Failed to find the " + position + " position of " + name + "/" + partition,
                Failures.asException(t));
        }
    }

    static <C> String encode(CursorCodec<C> codec, C cursor) {
        return checkLength(codec.encode(cursor));
    }

    /** The cursor after an entry, of a source that is {@link Bounded}. */
    <C> String after(String partition, E entry) {
        return encode(this.<C>cursorSource().cursors(), this.<Bounded<E, C>>source(Bounded.class).after(partition, entry));
    }

    /**
     * Reads the entry that ends at a cursor again.
     *
     * @param before where to read forward from, or null to read backward
     */
    <C> E find(String partition, @Nullable String before, String cursor) throws Exception {
        CursorSource<E, C> cursors = cursorSource();
        Bounded<E, C> order = source(Bounded.class);
        C end = cursors.cursors().decode(cursor);
        if (before == null) {
            for (E entry : this.<ReverseCursorSource<E, C>>source(ReverseCursorSource.class).readBackward(partition, end, 1).entries()) {
                if (order.compare(partition, order.after(partition, entry), end) == 0) {
                    return entry;
                }
            }
            throw gone(partition, cursor);
        }
        C at = cursors.cursors().decode(before);
        while (true) {
            Page<E, C> page = cursors.read(partition, at, options.pageSize());
            for (E entry : page.entries()) {
                int past = order.compare(partition, order.after(partition, entry), end);
                if (past == 0) {
                    return entry;
                } else if (past > 0) {
                    throw gone(partition, cursor);
                }
            }
            if (!page.more() || order.compare(partition, page.next(), at) <= 0 || order.compare(partition, page.next(), end) >= 0) {
                throw gone(partition, cursor);
            }
            at = page.next();
        }
    }

    private FeedException gone(String partition, String cursor) {
        return new FeedException("The source of " + name + "/" + partition + " no longer has the entry that ends at " + cursor);
    }

    private static String checkLength(String cursor) {
        if (cursor.length() > CursorCodec.MAX_LENGTH) {
            throw new IllegalArgumentException(
                "Cursor exceeds max length " + CursorCodec.MAX_LENGTH + " (" + cursor.length() + ")");
        }
        return cursor;
    }

    /** Where a new or reset partition starts. */
    FeedStore.Start start(String partition) {
        return start(partition, true);
    }

    /** Where a partition starts, optionally consulting {@link FeedSpec#initialPosition(Function)}. */
    FeedStore.Start start(String partition, boolean useInitialPosition) {
        if (acknowledged()) {
            return new FeedStore.Start(name, partition, null, null, null, false, null, null);
        }
        if (useInitialPosition && spec.initialPositionFn() != null) {
            Position initial = spec.initialPositionFn().apply(partition);
            if (initial != null) {
                return from(partition, locate(partition, initial));
            }
        }
        boolean backward = direction.startsBackward();
        boolean startLatest = backward || spec.startAt() == StartAt.LATEST;
        String at = locate(partition, startLatest ? Position.LATEST : Position.BEGINNING);
        return new FeedStore.Start(name, partition, at, null, backward ? at : null, false, null, null);
    }

    /**
     * Where a sought partition goes on. {@link FeedDirection#BACKWARD_THEN_FORWARD} reads forward from there, without its
     * backward scan, and for {@link FeedDirection#BACKWARD} it is how far down the next burst reads.
     */
    FeedStore.Start from(String partition, String cursor) {
        boolean bursts = direction == FeedDirection.BACKWARD;
        return new FeedStore.Start(name, partition, cursor, bursts ? cursor : null, null,
            bursts || direction == FeedDirection.BACKWARD_THEN_FORWARD, null, null);
    }

    /** A replay from one cursor to another. */
    <C> FeedStore.Start replay(String id, String partition, String from, String to) {
        Bounded<E, C> order = source(Bounded.class);
        CursorCodec<C> codec = this.<C>cursorSource().cursors();
        if (order.compare(partition, codec.decode(from), codec.decode(to)) > 0) {
            throw new IllegalArgumentException("A replay can't go from " + from + " back to " + to);
        }
        if (isRelay() && order.compare(partition, codec.decode(from), codec.decode(locate(partition, Position.BEGINNING))) < 0) {
            throw new IllegalArgumentException("Events after " + from + " were deleted by the published feed's retention; the oldest cursor left is "
                + locate(partition, Position.BEGINNING));
        }
        return new FeedStore.Start(name, Feeds.REPLAY_LANE_PREFIX + id, from, from, to, false, partition, null);
    }

    /** Splits a replay range into up to {@code chunks} parallel replay rows via {@link Splittable}. */
    <C> List<FeedStore.Start> splitReplay(String baseId, String partition, String from, String to, int chunks) {
        if (chunks < 1) {
            throw new IllegalArgumentException("chunks must be >= 1, not " + chunks);
        }
        Bounded<E, C> order = source(Bounded.class);
        Splittable<C> splittable = source(Splittable.class);
        CursorCodec<C> codec = this.<C>cursorSource().cursors();
        C fromCursor = codec.decode(from);
        C toCursor = codec.decode(to);
        if (order.compare(partition, fromCursor, toCursor) > 0) {
            throw new IllegalArgumentException("A replay can't go from " + from + " back to " + to);
        }
        if (isRelay() && order.compare(partition, fromCursor, codec.decode(locate(partition, Position.BEGINNING))) < 0) {
            throw new IllegalArgumentException("Events after " + from + " were deleted by the published feed's retention; the oldest cursor left is "
                + locate(partition, Position.BEGINNING));
        }
        List<Splittable.Range<C>> ranges;
        try {
            ranges = splittable.split(partition, fromCursor, toCursor, chunks);
        } catch (RuntimeException e) {
            throw e;
        } catch (Throwable t) {
            throw new FeedException("Failed to split replay for " + name + "/" + partition, Failures.asException(t));
        }
        if (ranges.isEmpty()) {
            throw new IllegalStateException("Splittable.split returned no ranges for " + name + "/" + partition);
        }
        List<FeedStore.Start> starts = new ArrayList<>(ranges.size());
        C expectedFrom = fromCursor;
        for (int i = 0; i < ranges.size(); i++) {
            Splittable.Range<C> r = ranges.get(i);
            if (order.compare(partition, r.from(), expectedFrom) != 0) {
                throw new IllegalStateException("Non-contiguous split range at index " + i + " for " + name + "/" + partition);
            }
            if (order.compare(partition, r.from(), r.to()) > 0) {
                throw new IllegalStateException("Inverted split range at index " + i + " for " + name + "/" + partition);
            }
            String chunkId = ranges.size() == 1 ? baseId : baseId + "/" + (i + 1);
            String lo = encode(codec, r.from());
            String hi = encode(codec, r.to());
            starts.add(new FeedStore.Start(name, Feeds.REPLAY_LANE_PREFIX + chunkId, lo, lo, hi, false, partition, null));
            expectedFrom = r.to();
        }
        if (order.compare(partition, expectedFrom, toCursor) != 0) {
            throw new IllegalStateException("Split ranges did not reach upper bound " + to + " for " + name + "/" + partition);
        }
        return List.copyOf(starts);
    }

    <C> PeekPage<E> peek(String partition, String cursor, int max, boolean backward) {
        if (max < 1) {
            throw new IllegalArgumentException("max must be >= 1, not " + max);
        }
        CursorSource<E, C> cursors = cursorSource();
        @Nullable ReverseCursorSource<E, C> reverse = backward ? source(ReverseCursorSource.class) : null;
        C from = cursors.cursors().decode(checkLength(cursor));
        try {
            Page<E, C> page = reverse != null ? reverse.readBackward(partition, from, max) : cursors.read(partition, from, max);
            return new PeekPage<>(name, partition, cursor, page.entries(), encode(cursors.cursors(), page.next()), page.more());
        } catch (Exception e) {
            throw new FeedException("Failed to peek at " + name + "/" + partition, e);
        }
    }

    /**
     * The status of feeds in these rows, of which the first of a feed is its own. It asks the sources for the lags, a few
     * at once, and leaves out those of one that takes too long.
     *
     * @param deadLetters how many a feed has, if any
     */
    static List<FeedStatus> statuses(
        Collection<? extends Feed<?>> feeds, List<FeedRow> rows, Map<String, Long> deadLetters, Duration lagTimeout
    ) {
        Map<String, List<FeedRow>> byFeed = rows.stream().collect(Collectors.groupingBy(FeedRow::feed));
        Map<Long, Long> lags = new ConcurrentHashMap<>();
        long end = System.nanoTime() + lagTimeout.toNanos();
        ExecutorService threads = Executors.newFixedThreadPool(LAG_READERS, Thread.ofVirtual().factory());
        try {
            threads.invokeAll(feeds.stream().map(feed -> Executors.callable(() -> {
                for (FeedRow row : byFeed.getOrDefault(feed.name(), List.of())) {
                    Long lag = row.isPartition() && System.nanoTime() - end < 0 ? feed.lag(row.partition(), row.cursor()) : null;
                    if (lag != null) {
                        lags.put(row.id(), lag);
                    }
                }
            })).toList(), lagTimeout.toNanos(), TimeUnit.NANOSECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } finally {
            threads.shutdownNow();
        }
        return feeds.stream().map(feed ->
            feed.status(byFeed.getOrDefault(feed.name(), List.of()), lags, deadLetters.getOrDefault(feed.name(), 0L))).toList();
    }

    FeedStatus status(List<FeedRow> rows, Map<Long, Long> lags, long deadLetters) {
        FeedRow self = rows.isEmpty() ? null : rows.getFirst();
        Instant pausedAt = self != null ? self.pausedAt() : null;
        return new FeedStatus(name, pausedAt != null, pausedAt, self != null ? self.pausedReason() : null,
            self != null ? self.pausedBy() : null, direction, deduplicates(),
            rows.stream().filter(FeedRow::isPartition).map(row -> row.status(lags.get(row.id()))).toList(), deadLetters);
    }

    /** How many entries come after {@code cursor}, or null if the source doesn't tell. */
    <C> @Nullable Long lag(String partition, @Nullable String cursor) {
        if (cursor == null || !source.supports(Lag.class)) {
            return null;
        }
        try {
            return this.<Lag<C>>source(Lag.class).behind(partition, this.<C>cursorSource().cursors().decode(cursor));
        } catch (Exception e) {
            log.debug("Failed to read the lag of {}/{}", name, partition, e);
            return null;
        }
    }

    @Override
    public String toString() {
        return "Feed[" + name + "]";
    }
}
