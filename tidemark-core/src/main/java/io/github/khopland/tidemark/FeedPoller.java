package io.github.khopland.tidemark;

import java.sql.SQLException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.function.BooleanSupplier;
import java.util.function.Function;
import javax.sql.DataSource;

import io.github.khopland.tidemark.FeedObserver.PollOutcome;
import io.github.khopland.tidemark.source.AckSource;
import io.github.khopland.tidemark.source.Bounded;
import io.github.khopland.tidemark.source.Delivery;

import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.MDC;

/** Reads partitions and replays, a page at a time. */
final class FeedPoller {

    /** Who paused a partition that {@link FeedSpec#stopOnError}, {@link Outcome.Pause}, or {@link FeedOptions#maxConsecutiveFailures} stopped. */
    static final String AUTO_STOP = "auto-stop";
    private static final int MAX_ERROR_LENGTH = 2_000;
    private static final Logger log = LoggerFactory.getLogger(FeedPoller.class);

    /** Internal control-flow exception for {@link Outcome.RetryAfter}. */
    private static final class RetryOutcomeException extends Exception {
        final Duration delay;

        RetryOutcomeException(Duration delay, @Nullable String reason) {
            super(reason != null ? reason : "Handler requested retry after " + delay);
            this.delay = delay;
        }
    }

    /** Internal control-flow exception for {@link Outcome.DeadLetter}. */
    private static final class DeadLetterOutcomeException extends Exception {
        DeadLetterOutcomeException(String reason, @Nullable Throwable cause) {
            super(reason, cause);
        }
    }

    /** Internal control-flow exception for {@link Outcome.Pause}. */
    private static final class PauseOutcomeException extends Exception {
        PauseOutcomeException(String reason) {
            super(reason);
        }
    }

    private final BooleanSupplier running;
    private final DataSource dataSource;
    private final FeedStore store;
    private final FeedObserver observer;
    private final Map<Class<?>, Function<FeedContext, ?>> contexts;

    FeedPoller(
        BooleanSupplier running, DataSource dataSource, FeedStore store, FeedObserver observer,
        Map<Class<?>, Function<FeedContext, ?>> contexts
    ) {
        this.running = running;
        this.dataSource = dataSource;
        this.store = store;
        this.observer = observer;
        this.contexts = contexts;
    }

    /**
     * How a turn ended, and the row as it was then.
     *
     * @param givenBack whether its last page gave the partition back as it committed
     * @param due       in how long the partition is due then, or null if that isn't known
     */
    record Turn(FeedRow row, TurnEnd end, boolean givenBack, @Nullable Duration due) {}

    /** How a turn ends after a page, or null if it goes on. */
    @FunctionalInterface
    private interface After {
        /**
         * @param more  whether there is more to read
         * @param quiet for how long nothing was handled
         */
        TurnEnd.@Nullable Release page(boolean more, Duration quiet);
    }

    /** Reads a partition or replay until nothing is left, or for as long as a turn may take. */
    <E> Turn read(Feed<E> feed, Lease lease, Duration limit) {
        long start = System.nanoTime();
        After after = (more, quiet) -> !more ? new TurnEnd.Release(feed.options().pollAfter(quiet), true)
            : !running.getAsBoolean() || !lease.valid() || System.nanoTime() - start >= limit.toNanos()
                ? new TurnEnd.Release(Duration.ZERO, true) : null;
        FeedRow row = lease.row();
        try (var _ = MDC.putCloseable("feed", feed.name());
             var _ = MDC.putCloseable("feed.partition", row.reads());
             var _ = row.isReplay() ? MDC.putCloseable("feed.replay", row.replayId()) : null) {
            while (true) {
                FeedSpec.RateLimit rateLimit = feed.rateLimit();
                if (rateLimit != null && !row.isReplay()) {
                    FeedStore.RateLimitDecision decision = store.takeRateLimit(feed.name(), rateLimit);
                    if (!decision.allowed()) {
                        return new Turn(row, new TurnEnd.Release(decision.retryAfter(), false), false, null);
                    }
                }
                Page<E, ?> page = new Page<>(feed, row, lease, after);
                TurnEnd end = page.run();
                row = page.row;
                if (page.givenBack != null) {
                    return new Turn(row, page.givenBack, true, page.due);
                }
                if (end == null) {
                    end = after.page(page.more, row.quiet());
                }
                if (end != null) {
                    return new Turn(row, end, false, null);
                }
            }
        }
    }

    private void observe(FeedRow row, PollOutcome outcome, int raw, int accepted, int ingested, int rejected, long start) {
        observer.onPollCompleted(new FeedObserver.Poll(row.feed(), row.reads(), row.isReplay(), outcome, raw, accepted,
            ingested, rejected, System.nanoTime() - start));
    }

    private FeedRow active(Feed<?> feed, String partition) {
        FeedRow row = feed.has(partition) ? store.row(feed.name(), partition) : null;
        if (row == null) {
            throw new IllegalStateException("Partition '" + partition + "' is not active");
        }
        return row;
    }

    /** Runs entries that no source gave through the feed, without moving it. */
    <E> int inject(Feed<E> feed, String partition, List<E> entries) throws Exception {
        FeedRow row = active(feed, partition);
        Page<E, ?> page = new Page<>(feed, row, null, (_, _) -> null);
        try (FeedTx tx = new FeedTx(dataSource, true);
             var _ = MDC.putCloseable("feed", feed.name());
             var _ = MDC.putCloseable("feed.partition", partition)) {
            page.handle(tx, entries, feed.options().dedupScope() == DedupScope.PERSISTENT);
            if (page.ingested > 0) {
                store.injected(tx.connection(), row, page.ingested, "INJECT", Integer.toString(page.ingested));
                tx.commit();
                page.committed = tx;
            }
        }
        page.afterCommit();
        return page.ingested;
    }

    /** Handles the entry of a dead letter, which is gone when that commits. False if somebody else was first. */
    <E> boolean retry(Feed<E> feed, FeedStore.Letter dead) throws Exception {
        DeadLetter letter = dead.letter();
        String partition = letter.partition();
        FeedRow row = active(feed, partition);
        Page<E, ?> page = new Page<>(feed, row, null, (_, _) -> null);
        try (var _ = MDC.putCloseable("feed", feed.name()); var _ = MDC.putCloseable("feed.partition", partition)) {
            E entry = feed.find(partition, dead.before(), Objects.requireNonNull(letter.cursor(), "cursor"));
            try (FeedTx tx = new FeedTx(dataSource, true)) {
                if (!store.takeDeadLetter(tx.connection(), feed.name(), letter.id())) {
                    return false;
                }
                page.handle(tx, List.of(entry), feed.options().dedupScope() == DedupScope.PERSISTENT);
                store.injected(tx.connection(), row, page.ingested, "RETRY_DEAD_LETTER", letter.cursor());
                tx.commit();
                page.committed = tx;
            }
        } catch (Throwable t) {
            Exception e = Failures.asException(t);
            store.deadLetterFailed(feed.name(), letter.id(), truncate(e.toString()));
            throw e;
        }
        page.afterCommit();
        return true;
    }

    /** One page of a partition or replay. */
    private final class Page<E, R> {

        private final Feed<E> feed;
        private final @Nullable Lease lease;
        private final After after;
        private FeedRow row;
        private @Nullable FeedTx committed;
        private boolean more;
        /** How the turn ended, if the page gave the partition back as it committed, and in how long that is due. */
        private TurnEnd.@Nullable Release givenBack;
        private @Nullable Duration due;
        private int raw;
        private int accepted;
        private int ingested;
        private boolean filtered;
        /** What a queue delivered, and what became of it. */
        private List<Delivery<E, R>> deliveries = List.of();
        private final List<R> done = new ArrayList<>();
        private final List<R> rejected = new ArrayList<>();
        /** The failures of entries that were rejected because an operator allowed it. */
        private final List<String> skipped = new ArrayList<>();
        private @Nullable E last;
        private @Nullable Exception halt;
        private @Nullable String detail;

        private final List<FeedTx> laneCommitted = new ArrayList<>();

        /** @param lease null for entries that don't move the feed */
        Page(Feed<E> feed, FeedRow row, @Nullable Lease lease, After after) {
            this.feed = feed;
            this.row = row;
            this.lease = lease;
            this.after = after;
        }

        /** Returns how the turn ends, or null if this page is no reason for that. */
        @Nullable TurnEnd run() {
            long start = System.nanoTime();
            FeedRow before = row;
            try (FeedObserver.Scope scope = observer.openPollScope(feed.name(), row.reads(), row.isReplay())) {
                try {
                    if (!row.isReplay() && !feed.has(row.partition()) && !feed.partitions().contains(row.partition())) {
                        return new TurnEnd.Park();
                    }
                    if (!row.isReplay() && row.cursor() == null && !feed.acknowledged()) {
                        store.create(List.of(feed.start(row.partition())));
                        row = Objects.requireNonNull(store.row(feed.name(), row.partition()));
                    }
                    PollOutcome outcome = feed.acknowledged() ? receive() : read();
                    long elapsed = System.nanoTime() - start;
                    feed.recordPageSuccess(elapsed, raw);
                    observe(before, outcome, raw, accepted, ingested, rejected.size(), start);
                    return null;
                } catch (FeedChangedException e) {
                    log.debug("{}; reading it again", e.getMessage());
                    return TurnEnd.AGAIN;
                } catch (PauseOutcomeException e) {
                    scope.onError(e);
                    if (!row.isReplay()) {
                        store.pause(feed.name(), row.partition(), true, truncate(e.getMessage()), AUTO_STOP);
                    }
                    observe(before, PollOutcome.STOPPED, raw, accepted, 0, 0, start);
                    return new TurnEnd.Fail(truncate(e.getMessage()), feed.options().backoff(row.failures() + 1));
                } catch (RetryOutcomeException e) {
                    scope.onError(e);
                    feed.recordPageFailure();
                    observe(before, PollOutcome.FAILED, raw, accepted, 0, 0, start);
                    return new TurnEnd.Fail(truncate(e.getMessage()), e.delay);
                } catch (Throwable t) {
                    Exception e = Failures.asException(t);
                    scope.onError(t);
                    if (interrupted()) {
                        log.debug("Interrupted while reading {}", name(), e);
                        return TurnEnd.AGAIN;
                    }
                    feed.recordPageFailure();
                    boolean kept = committed != null;
                    boolean stopped = stopped(e);
                    ErrorClassifier.Classification classification = feed.errorClassifier().classify(e);
                    Duration backoff = classification.retryAfter() != null
                        ? classification.retryAfter()
                        : feed.options().backoff(row.failures() + 1);
                    observe(before, stopped ? PollOutcome.STOPPED : PollOutcome.FAILED, raw, accepted, kept ? ingested : 0,
                        kept ? rejected.size() : 0, start);
                    return new TurnEnd.Fail(error(e), backoff);
                }
            }
        }

        private String name() {
            return feed.name() + "/" + row.partition();
        }

        private boolean interrupted() {
            return lease != null && lease.interrupted();
        }

        private String error(Exception e) {
            return truncate(detail != null ? detail : e.toString());
        }

        /** Pauses the partition if this failure is one too many or too bad, and returns whether it did. */
        private boolean stopped(Exception e) {
            int failures = row.failures() + 1;
            String error = error(e);
            try {
                if (!row.isReplay() && feed.shouldStopOnError(e, failures)) {
                    store.pause(feed.name(), row.partition(), true, truncate("Stopped on error: " + error), AUTO_STOP);
                    log.error("Feed {} stopped automatically after error: {}", name(), error, e);
                    return true;
                }
            } catch (RuntimeException f) {
                log.warn("Failed to stop feed {}", name(), f);
            }
            if (failures == 1) {
                log.warn("Failed to read feed {}; it is retried with backoff", name(), e);
            } else {
                log.warn("Failed to read feed {}, {} times in a row: {}", name(), failures, error);
            }
            return false;
        }

        private PollOutcome read() throws Exception {
            if (!row.isReplay() && feed.keyErrorPolicy() == KeyErrorPolicy.PARK_KEY && feed.source().supports(Bounded.class)) {
                drainParkedKeys();
            }
            FeedStep<E> step = FeedStep.read(feed, row);
            raw = step.entries().size();
            if (step.idle()) {
                return idle();
            }
            if (!row.isReplay() && feed.usesKeyedCommitLanes()) {
                processKeyedLanes(step);
            } else {
                process(step);
            }
            afterCommit();
            more = step.more();
            if (halt != null) {
                throw halt;
            }
            return raw == 0 ? PollOutcome.EMPTY : PollOutcome.PROCESSED;
        }

        private PollOutcome receive() throws Exception {
            AckSource<E, R> source = feed.source(AckSource.class);
            String lane = row.partition();
            deliveries = source.receive(lane, feed.effectivePageSize());
            raw = deliveries.size();
            if (raw == 0) {
                return idle();
            }
            more = raw >= feed.effectivePageSize();
            try {
                process(FeedStep.delivered(deliveries.stream().filter(Delivery::decoded).map(Delivery::entry).toList(), more));
            } catch (Throwable t) {
                try {
                    source.nack(lane, deliveries.stream().map(Delivery::receipt).toList());
                } catch (Throwable suppressed) {
                    t.addSuppressed(suppressed);
                }
                throw t;
            }
            settle("release", deliveries.subList(done.size() + rejected.size(), raw).stream().map(Delivery::receipt).toList(), source::nack);
            settle("reject", rejected, source::reject);
            settle("ack", done, source::ack);
            afterCommit();
            if (halt != null) {
                throw halt;
            }
            return PollOutcome.PROCESSED;
        }

        private void settle(String how, List<R> receipts, Settle<R> call) {
            try {
                if (!receipts.isEmpty()) {
                    call.accept(row.partition(), receipts);
                }
            } catch (Throwable t) {
                Failures.rethrowFatal(t);
                log.warn("Failed to {} {} deliveries on feed {}/{}; the broker may redeliver them", how, receipts.size(),
                    feed.name(), row.partition(), t);
            }
        }

        private PollOutcome idle() {
            if (feed.deduplicates() && feed.dedupRefresh() == null) {
                store.endRun(row, leased().id()); // nothing left to read ends a run
            }
            return PollOutcome.EMPTY;
        }

        private record ShardedEntry<E>(Entry<E> entry, @Nullable String shardKey, @Nullable String beforeCursor) {}

        private record LaneResult(int ingested, FeedTx tx) {}

        /** Drains due parked keys in strict per-key FIFO order without blocking live traffic. */
        private void drainParkedKeys() throws Exception {
            Set<String> failedThisTurn = new HashSet<>();
            while (true) {
                if (lease != null) {
                    lease.check();
                }
                List<ParkedKey> due = store.dueParkedKeys(feed.name(), row.partition(), 64);
                List<ParkedKey> runnable = due.stream()
                    .filter(p -> p.cursor() != null && !failedThisTurn.contains(p.shardKey()))
                    .toList();
                if (runnable.isEmpty()) {
                    return;
                }
                for (ParkedKey parked : runnable) {
                    try {
                        E rawEntry = feed.find(row.partition(), parked.beforeCursor(), Objects.requireNonNull(parked.cursor()));
                        FeedTx committedTx = null;
                        try (FeedTx tx = new FeedTx(dataSource, true)) {
                            if (!store.deleteParkedKey(tx.connection(), feed.name(), parked.id())) {
                                continue;
                            }
                            Entry<E> wrapped = feed.wrap(row, List.of(rawEntry)).getFirst();
                            List<Entry<E>> enriched = feed.runAsyncSteps(List.of(wrapped));
                            Outcome outcome = feed.handle(enriched, new FeedContext(row, tx, contexts, false));
                            switch (outcome) {
                                case Outcome.Ok _, Outcome.Skip _ -> {
                                    tx.flush();
                                    fence(tx);
                                    tx.commit();
                                    committedTx = tx;
                                }
                                case Outcome.RetryAfter r -> throw new RetryOutcomeException(r.delay(), r.reason());
                                case Outcome.DeadLetter d -> throw new DeadLetterOutcomeException(d.reason(), d.cause());
                                case Outcome.Pause p -> throw new PauseOutcomeException(p.reason());
                            }
                        }
                        if (committedTx != null) {
                            committedTx.committed();
                        }
                    } catch (FeedChangedException | PauseOutcomeException e) {
                        throw e;
                    } catch (Throwable t) {
                        Failures.rethrowFatal(t);
                        if (interrupted()) {
                            throw Failures.asException(t);
                        }
                        Exception e = Failures.asException(t);
                        Duration retryAfter = t instanceof RetryOutcomeException r
                            ? r.delay : feed.options().backoff(parked.attempts() + 1);
                        store.parkedKeyFailed(row, leased().id(), parked.shardKey(), truncate(e.toString()), retryAfter);
                        failedThisTurn.add(parked.shardKey());
                    }
                }
            }
        }

        /**
         * Processes a page using key-sharded concurrent commit lanes and optional per-key parking
         * ({@link KeyErrorPolicy#PARK_KEY}) so a failing key never blocks other keys on the partition.
         *
         * <p>One lane commits with the position, as any page. Several each commit by themselves before the position moves, so if
         * one fails, or the node dies in between, the page is read again and the others handle their entries again.
         */
        private void processKeyedLanes(FeedStep<E> step) throws Exception {
            List<Entry<E>> wrapped = feed.wrap(row, step.entries());
            Map<Entry<E>, @Nullable String> beforeCursors = new HashMap<>(wrapped.size());
            boolean bounded = feed.source().supports(Bounded.class);
            boolean backward = !row.isReplay() && feed.readsBackward(row.scanned());
            if (bounded) {
                String prev = backward ? null : row.cursor();
                for (Entry<E> entry : wrapped) {
                    beforeCursors.put(entry, prev);
                    prev = entry.cursor();
                }
            }
            List<Entry<E>> kept = feed.filter(wrapped);
            accepted += kept.size();
            List<Entry<E>> coalesced = feed.coalesce(kept);
            if (lease != null) {
                lease.check();
            }
            List<Entry<E>> enriched = feed.runAsyncSteps(coalesced);
            if (lease != null) {
                lease.check();
            }
            if (enriched.isEmpty()) {
                try (FeedTx tx = new FeedTx(dataSource, false)) {
                    advance(tx, step, true);
                }
                return;
            }

            boolean parkOnError = feed.keyErrorPolicy() == KeyErrorPolicy.PARK_KEY;
            Set<String> distinctKeys = new LinkedHashSet<>();
            List<ShardedEntry<E>> sharded = new ArrayList<>(enriched.size());
            for (int i = 0; i < enriched.size(); i++) {
                Entry<E> entry = enriched.get(i);
                String key = feed.shardKey(entry);
                if (key != null) {
                    distinctKeys.add(key);
                }
                String before = i < coalesced.size() ? beforeCursors.get(coalesced.get(i)) : row.cursor();
                sharded.add(new ShardedEntry<>(entry, key, before));
            }
            Set<String> alreadyParked = parkOnError
                ? store.activeParkedKeys(feed.name(), row.partition(), distinctKeys)
                : Set.of();

            int laneCount = Math.min(sharded.size(), Math.max(1, feed.commitLanes()));
            Map<Integer, List<ShardedEntry<E>>> buckets = new TreeMap<>();
            int rr = 0;
            for (ShardedEntry<E> item : sharded) {
                int lane = item.shardKey() != null
                    ? Math.floorMod(item.shardKey().hashCode(), laneCount)
                    : (rr++ % laneCount);
                buckets.computeIfAbsent(lane, _ -> new ArrayList<>()).add(item);
            }

            if (buckets.size() == 1) {
                try (FeedTx tx = new FeedTx(dataSource, false)) {
                    ingested += handleLane(tx, buckets.values().iterator().next(), alreadyParked, parkOnError, step.keepsKeys());
                    advance(tx, step, true);
                }
                return;
            }

            List<LaneResult> results = new ArrayList<>(buckets.size());
            try (ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor()) {
                List<Future<LaneResult>> futures = new ArrayList<>(buckets.size());
                for (List<ShardedEntry<E>> bucket : buckets.values()) {
                    futures.add(executor.submit(() -> runCommitLane(bucket, alreadyParked, parkOnError, step.keepsKeys())));
                }
                for (Future<LaneResult> future : futures) {
                    try {
                        results.add(future.get());
                    } catch (ExecutionException e) {
                        futures.forEach(f -> f.cancel(true));
                        Throwable cause = e.getCause();
                        if (cause instanceof Exception ex) {
                            throw ex;
                        }
                        if (cause instanceof Error err) {
                            throw err;
                        }
                        throw new FeedException("Commit lane failed", cause);
                    } catch (InterruptedException e) {
                        futures.forEach(f -> f.cancel(true));
                        Thread.currentThread().interrupt();
                        throw e;
                    }
                }
            }

            for (LaneResult r : results) {
                ingested += r.ingested();
                laneCommitted.add(r.tx());
            }
            try (FeedTx tx = new FeedTx(dataSource, false)) {
                advance(tx, step, true);
            }
        }

        /** Handles the entries of one of several lanes, and commits them ahead of the position. */
        private LaneResult runCommitLane(
            List<ShardedEntry<E>> items,
            Set<String> alreadyParked,
            boolean parkOnError,
            boolean keepKeys
        ) throws Exception {
            try (FeedTx tx = new FeedTx(dataSource, false)) {
                int laneIngested = handleLane(tx, items, alreadyParked, parkOnError, keepKeys);
                fence(tx);
                tx.commit();
                return new LaneResult(laneIngested, tx);
            }
        }

        /** For just before a commit that doesn't move the position, which would find out by itself. */
        private void fence(FeedTx tx) throws SQLException {
            if (!store.fence(tx.connection(), row, leased().id())) {
                throw new FeedChangedException("Changed while it was read: " + name());
            }
        }

        /** Handles the entries of a lane in {@code tx}, parks those that fail if that is allowed, and returns how many it handled. */
        private int handleLane(
            FeedTx tx,
            List<ShardedEntry<E>> items,
            Set<String> alreadyParked,
            boolean parkOnError,
            boolean keepKeys
        ) throws Exception {
            int laneIngested = 0;
            Set<String> parkedInLane = new HashSet<>(alreadyParked);
            for (ShardedEntry<E> item : items) {
                if (lease != null) {
                    lease.check();
                }
                Entry<E> entry = item.entry();
                String shardKey = item.shardKey();
                if (parkOnError && shardKey != null && parkedInLane.contains(shardKey)) {
                    store.putParkedKey(tx.connection(), row, shardKey, item.beforeCursor(), entry.cursor(),
                        "Queued behind parked key " + shardKey, feed.options().backoff(1));
                    continue;
                }
                FeedTx.Mark mark = tx.mark();
                try {
                    List<Entry<E>> unseen = unseen(tx, List.of(entry), keepKeys);
                    if (unseen.isEmpty()) {
                        continue;
                    }
                    if (feed.isShadow() && !row.shadowPromoted()) {
                        recordShadowComparisons(unseen);
                    }
                    FeedTx.@Nullable Mark dryRunMark = feed.isDryRunRollback() && !row.shadowPromoted() ? tx.mark() : null;
                    boolean backward = !row.isReplay() && feed.readsBackward(row.scanned());
                    Outcome outcome = feed.handle(unseen, new FeedContext(row, tx, contexts, backward));
                    switch (outcome) {
                        case Outcome.Ok _ -> {
                            tx.flush();
                            if (dryRunMark != null) {
                                tx.undo(dryRunMark);
                            }
                            laneIngested += unseen.size();
                        }
                        case Outcome.Skip _ -> {
                            tx.flush();
                            if (dryRunMark != null) {
                                tx.undo(dryRunMark);
                            }
                        }
                        case Outcome.RetryAfter r -> throw new RetryOutcomeException(r.delay(), r.reason());
                        case Outcome.DeadLetter d -> throw new DeadLetterOutcomeException(d.reason(), d.cause());
                        case Outcome.Pause p -> throw new PauseOutcomeException(p.reason());
                    }
                } catch (FeedChangedException | PauseOutcomeException e) {
                    throw e;
                } catch (Throwable t) {
                    Failures.rethrowFatal(t);
                    if (!parkOnError || shardKey == null || interrupted()) {
                        throw Failures.asException(t);
                    }
                    tx.undo(mark);
                    Duration retryAfter = t instanceof RetryOutcomeException r
                        ? r.delay : feed.options().backoff(1);
                    store.putParkedKey(tx.connection(), row, shardKey, item.beforeCursor(), entry.cursor(),
                        truncate(t.toString()), retryAfter);
                    parkedInLane.add(shardKey);
                }
            }
            return laneIngested;
        }

        /** Handles the page and moves on. Entries that fail are rejected, if that is allowed, or {@link #halt} it. */
        private void process(FeedStep<E> step) throws Exception {
            boolean isolates = !feed.isRelay()
                && (feed.acknowledged() || feed.options().poisonPolicy() == PoisonPolicy.DEAD_LETTER || row.skips() > 0);
            if (step.entries().size() == raw) {
                try (FeedTx tx = new FeedTx(dataSource, feed.acknowledged())) {
                    handle(tx, step.entries(), step.keepsKeys());
                    advance(tx, step, true);
                    deliveries.forEach(d -> done.add(d.receipt()));
                    return;
                } catch (FeedChangedException | RetryOutcomeException | PauseOutcomeException e) {
                    throw e;
                } catch (Throwable t) {
                    Failures.rethrowFatal(t);
                    boolean explicitDlq = t instanceof DeadLetterOutcomeException;
                    boolean transientErr = !explicitDlq
                        && feed.errorClassifier().classify(t).kind() == ErrorClassifier.Kind.TRANSIENT;
                    if ((!isolates && !explicitDlq) || transientErr || interrupted()) {
                        throw t;
                    }
                    // Perhaps the database failed, and not an entry: only one that fails by itself is to blame
                }
            }
            List<Delivery<E, R>> parts = deliveries;
            accepted = 0;
            ingested = 0;
            if (!feed.acknowledged()) { // the filter may need the whole page
                List<Entry<E>> filteredEntries = feed.filter(feed.wrap(row, step.entries()));
                parts = filteredEntries.stream().map(e -> Page.<E, R>delivery(e.value())).toList();
                accepted = parts.size();
                filtered = true;
            }
            try (FeedTx tx = new FeedTx(dataSource, feed.acknowledged())) {
                if (parts.size() > 1) {
                    halves(tx, parts);
                } else if (!parts.isEmpty()) {
                    attempt(tx, parts);
                }
                if (halt == null) {
                    advance(tx, step, true);
                } else {
                    FeedStep<E> before = done.isEmpty() && rejected.isEmpty() ? null
                        : feed.acknowledged() ? step : step.until(feed, row, Objects.requireNonNull(last));
                    if (before == null) {
                        throw halt;
                    }
                    advance(tx, before, false);
                }
            }
        }

        @SuppressWarnings("unchecked")
        private static <E, R> Delivery<E, R> delivery(E entry) {
            return Delivery.of(entry, (R) entry);
        }

        /** Handles entries, or their halves if that fails, until those that fail are alone. */
        private void attempt(FeedTx tx, List<Delivery<E, R>> part) throws Exception {
            Exception failure = null;
            if (part.stream().allMatch(Delivery::decoded)) {
                int before = accepted;
                FeedTx.Mark mark = tx.mark();
                try {
                    handle(tx, part.stream().map(Delivery::entry).toList(), true);
                    part.forEach(d -> done(d, done));
                    return;
                } catch (FeedChangedException | RetryOutcomeException | PauseOutcomeException e) {
                    throw e;
                } catch (Throwable t) {
                    if (interrupted()) {
                        throw t;
                    }
                    if (!(t instanceof DeadLetterOutcomeException)
                        && feed.errorClassifier().classify(t).kind() == ErrorClassifier.Kind.TRANSIENT) {
                        throw t;
                    }
                    failure = Failures.asException(t);
                    accepted = before;
                    tx.undo(mark);
                }
            }
            if (part.size() > 1) {
                halves(tx, part);
            } else {
                giveUp(tx, part.getFirst(), failure);
            }
        }

        private void halves(FeedTx tx, List<Delivery<E, R>> part) throws Exception {
            attempt(tx, part.subList(0, part.size() / 2));
            if (halt == null) {
                attempt(tx, part.subList(part.size() / 2, part.size()));
            }
        }

        /** Rejects an entry, if that is allowed, or halts on it. */
        private void giveUp(FeedTx tx, Delivery<E, R> poison, @Nullable Exception failure) throws Exception {
            Exception cause = failure != null ? failure : Objects.requireNonNull(poison.failure());
            boolean explicitDlq = cause instanceof DeadLetterOutcomeException;
            String error = truncate(!feed.acknowledged() ? cause.toString() : "delivery " + poison.receipt()
                + (poison.decoded() ? " failed to filter or route: " : " can't be decoded: ") + cause);
            if (explicitDlq || feed.options().poisonPolicy() == PoisonPolicy.DEAD_LETTER) {
                log.error("Feed {}: {}; rejecting it (DEAD_LETTER)", name(), error, cause);
            } else if (skipped.size() < row.skips()) {
                skipped.add(error);
                log.warn("Feed {}: {}; rejecting it as allowed by skipFailing", name(), error, cause);
            } else {
                log.error("Feed {} halted: {}. It retries with backoff; deploy a fix, or call skipFailing() to reject it",
                    name(), error, cause);
                halt = cause;
                detail = error;
                return;
            }
            if (poison.decoded()) {
                Entry<E> wrapped = feed.wrap(row, List.of(poison.entry())).getFirst();
                boolean backward = !row.isReplay() && feed.readsBackward(row.scanned());
                feed.deadLetter(wrapped, cause, new FeedContext(row, tx, contexts, backward));
                tx.flush();
            }
            keep(tx, poison, error);
            done(poison, rejected);
        }

        /** Notes where to find an entry that is passed by, if it can be read again. */
        private void keep(FeedTx tx, Delivery<E, R> poison, String error) throws SQLException {
            String before = null;
            String cursor = null;
            if (!feed.acknowledged() && feed.source().supports(Bounded.class)) {
                cursor = feed.after(row.reads(), poison.entry());
                boolean backward = !row.isReplay() && feed.readsBackward(row.scanned());
                before = backward ? null : last != null ? feed.after(row.reads(), last) : row.cursor();
            }
            store.putDeadLetter(tx.connection(), row, before, cursor, error);
        }

        private void done(Delivery<E, R> delivery, List<R> how) {
            how.add(delivery.receipt());
            last = delivery.decoded() ? delivery.entry() : null;
        }

        /** Runs entries through the feed pipeline: wrap -> filter -> coalesce -> async enrich -> external relay -> dedup -> handle. */
        private void handle(FeedTx tx, List<E> rawEntries, boolean keepKeys) throws Exception {
            List<Entry<E>> wrapped = feed.wrap(row, rawEntries);
            List<Entry<E>> kept = filtered ? wrapped : feed.filter(wrapped);
            accepted += filtered ? 0 : kept.size();
            List<Entry<E>> coalesced = feed.coalesce(kept);
            if (lease != null) {
                lease.check();
            }
            // External async I/O enrichment runs on virtual threads with NO DB connection held
            List<Entry<E>> enriched = feed.runAsyncSteps(coalesced);
            if (lease != null) {
                lease.check();
            }
            List<Entry<E>> unseen = unseen(tx, enriched, keepKeys);
            if (!unseen.isEmpty()) {
                if (feed.isShadow() && !row.shadowPromoted()) {
                    recordShadowComparisons(unseen);
                }
                FeedTx.@Nullable Mark dryRunMark = feed.isDryRunRollback() && !row.shadowPromoted() ? tx.mark() : null;
                boolean backward = !row.isReplay() && feed.readsBackward(row.scanned());
                Outcome outcome = feed.handle(unseen, new FeedContext(row, tx, contexts, backward));
                switch (outcome) {
                    case Outcome.Ok _ -> {
                        tx.flush();
                        if (dryRunMark != null) {
                            tx.undo(dryRunMark);
                        }
                        ingested += unseen.size();
                    }
                    case Outcome.Skip _ -> {
                        tx.flush();
                        if (dryRunMark != null) {
                            tx.undo(dryRunMark);
                        }
                    }
                    case Outcome.RetryAfter r -> throw new RetryOutcomeException(r.delay(), r.reason());
                    case Outcome.DeadLetter d -> throw new DeadLetterOutcomeException(d.reason(), d.cause());
                    case Outcome.Pause p -> throw new PauseOutcomeException(p.reason());
                }
            }
        }

        private void recordShadowComparisons(List<Entry<E>> entries) throws Exception {
            String baseline = feed.shadowBaseline();
            if (baseline == null) {
                return;
            }
            for (Entry<E> entry : entries) {
                ShadowComparator.Mismatch mismatch = feed.compareShadow(entry);
                if (mismatch != null) {
                    store.putShadowDiff(feed.name(), baseline, row.reads(), entry.cursor(),
                        mismatch.baselineHash(), mismatch.shadowHash(), mismatch.detail());
                }
            }
        }

        private List<Entry<E>> unseen(FeedTx tx, List<Entry<E>> entries, boolean keepKeys) throws SQLException {
            if (!feed.deduplicates() || row.isReplay()) {
                return entries;
            }
            List<@Nullable String> keys = new ArrayList<>(entries.size());
            entries.forEach(e -> keys.add(feed.dedupKey(e)));
            Set<String> unseen = new HashSet<>();
            for (String key : keys) {
                if (key != null) {
                    unseen.add(key);
                }
            }
            if (keepKeys && !unseen.isEmpty()) {
                unseen = store.claimKeys(tx.connection(), row, unseen, feed.dedupRefresh());
            }
            List<Entry<E>> out = new ArrayList<>(entries.size());
            for (int i = 0; i < entries.size(); i++) {
                String key = keys.get(i);
                if (key == null || unseen.remove(key)) {
                    out.add(entries.get(i));
                }
            }
            return out;
        }

        private void advance(FeedTx tx, FeedStep<E> step, boolean healthy) throws SQLException {
            boolean allowed = skipped.isEmpty() || store.takeSkips(tx.connection(), row, skipped);
            TurnEnd.Release end = healthy && !holdsAfterCommit(tx, step) ? after.page(step.more() && !step.completed(), ingested > 0 ? Duration.ZERO : row.quiet()) : null;
            if (end != null) {
                leased().ending(end); // before the lease is gone, or renewing it would find that and interrupt the commit
            }
            try {
                FeedStore.Moved moved = allowed ? store.advance(tx.opened(), row, leased().id(), step, ingested, rejected.size(),
                    healthy, tx.durable(), end != null ? end.delay() : null) : null;
                if (moved == null) {
                    throw new FeedChangedException("Changed while it was read: " + name());
                }
                tx.commit();
                row = moved.row();
                due = moved.due();
                givenBack = end;
                committed = tx;
            } finally {
                if (end != null && givenBack == null) {
                    leased().goesOn();
                }
            }
        }

        /** Whether something is left to do after the commit, before the next page may be read, by any node. */
        private boolean holdsAfterCommit(FeedTx tx, FeedStep<E> step) {
            return feed.acknowledged() || step.runEnded() || tx.hasCallbacks() || laneCommitted.stream().anyMatch(FeedTx::hasCallbacks);
        }

        private Lease leased() {
            return Objects.requireNonNull(lease, "lease");
        }

        private void afterCommit() {
            for (FeedTx laneTx : laneCommitted) {
                laneTx.committed();
            }
            if (committed != null) {
                committed.committed();
            }
        }
    }

    @FunctionalInterface
    private interface Settle<R> {
        void accept(String lane, List<R> receipts) throws Exception;
    }

    private static String truncate(@Nullable String text) {
        String safe = text != null ? text : "";
        return safe.length() <= MAX_ERROR_LENGTH ? safe : safe.substring(0, MAX_ERROR_LENGTH - 3) + "...";
    }
}
