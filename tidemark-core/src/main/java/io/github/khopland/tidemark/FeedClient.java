package io.github.khopland.tidemark;

import io.github.khopland.tidemark.source.ReverseCursorSource;
import java.sql.SQLException;
import java.util.Comparator;
import java.util.List;
import java.util.Objects;
import java.util.UUID;
import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Operates one feed: pausing, seeking, replaying, peeking, and reading its status and history. Get it from
 * {@link Feeds#feed(FeedSpec)}, or by name from {@link Feeds#feed(String)}. What it does, it does to all partitions
 * of the feed, unless it is narrowed to one:
 *
 * <pre>{@code
 * feeds.feed("orders").pause("broker maintenance", "kari");
 * feeds.feed("orders").partition("eu").seek(Position.at(yesterday));
 * }</pre>
 *
 * <p>The methods throw {@link IllegalStateException} before the feeds have started.
 *
 * @param <E> feed entry type
 */
public final class FeedClient<E> {

    private static final int MAX_RETRIES = 10_000;
    private static final Logger log = LoggerFactory.getLogger(FeedClient.class);

    private final Feed<E> feed;
    private final Feeds.Running feeds;
    private final FeedStore store;
    private final @Nullable String partition;

    FeedClient(Feed<E> feed, Feeds.Running feeds, FeedStore store, @Nullable String partition) {
        this.feed = feed;
        this.feeds = feeds;
        this.store = store;
        this.partition = partition;
    }

    public String name() {
        return feed.name();
    }

    /** Operates one partition. Skipping, replays, status and history are still the whole feed's. */
    public FeedClient<E> partition(String partition) {
        return new FeedClient<>(feed, feeds, store, Feed.checkPartition(partition));
    }

    private List<String> partitions() {
        return partition != null ? List.of(partition) : feed.partitions();
    }

    /** The partition to read from. */
    private String one() {
        List<String> partitions = partitions();
        if (partitions.size() != 1) {
            throw new IllegalArgumentException("Feed '" + feed.name() + "' has " + partitions.size() + " partitions; choose one with partition(...)");
        }
        return partitions.getFirst();
    }

    private String locate(String partition, Position position) {
        FeedRow row = position.equals(Position.CURRENT) ? store.row(feed.name(), partition) : null;
        return row != null && row.cursor() != null ? row.cursor() : feed.locate(partition, position);
    }

    // -------------------------------------------------------------------------
    // Pausing and moving
    // -------------------------------------------------------------------------

    /** Stops reading until {@link #resume}, replays too. */
    public void pause() {
        pause(null, null);
    }

    public void pause(@Nullable String reason, @Nullable String pausedBy) {
        store.pause(feed.name(), partition, true, reason, pausedBy);
    }

    /** Reads on. A partition paused on its own stays paused when the feed is resumed. */
    public void resume() {
        store.pause(feed.name(), partition, false, null, null);
        pollNow();
    }

    /** Stops reading, for good unless it is sought. */
    public void complete() {
        store.complete(feed.name(), partition, "COMPLETE", null);
    }

    /** Reads now, new partitions too, rather than after the poll interval or a retry's backoff. */
    public void pollNow() {
        try {
            feeds.keeper().create(feed, partitions());
        } finally {
            feeds.wake(List.of(feed.name()), partition);
        }
    }

    /**
     * Goes on from {@code to}. {@link Position#BEGINNING} also forgets the deduplication keys and the dead letters, so
     * what is read again is handled again. A {@link FeedDirection#BACKWARD_THEN_FORWARD} feed reads forward from there, without finishing its
     * backward scan; {@link FeedDirection#BACKWARD} reads later bursts down to it.
     */
    public void seek(Position to) {
        move(partitions().stream().map(p -> feed.from(p, locate(p, to))).toList(), to.equals(Position.BEGINNING), "SEEK", to.toString());
    }

    /**
     * Seeds missing partitions (or those without a cursor yet) at {@code to}, without overwriting any
     * partition that already has a saved cursor. Safe to call on every application startup when
     * migrating cursors from a legacy feed table.
     *
     * @return {@code true} if at least one partition was seeded
     */
    public boolean seedIfAbsent(Position to) {
        Objects.requireNonNull(to, "to");
        List<String> targets = partitions();
        feeds.keeper().create(feed, targets);
        List<FeedStore.Start> starts = targets.stream().map(p -> feed.from(p, locate(p, to))).toList();
        return store.seed(feed.name(), partition, starts, to.toString()) > 0;
    }

    /**
     * Starts over as if new: forgets the deduplication keys and the dead letters, runs {@link FeedSpec#onResetTx}
     * inside the same transaction, calls {@link FeedSpec#onReset}, and resumes what is paused, each partition too
     * when the whole feed is reset.
     */
    public void reset() {
        List<String> partitions = partitions();
        FeedSpec.ResetHandler txReset = feed.onResetTx();
        Db.Work<@Nullable Void> txWork = txReset == null ? null : conn -> {
            for (String p : partitions) {
                try {
                    txReset.onReset(p, conn);
                } catch (java.sql.SQLException e) {
                    throw e;
                } catch (Exception e) {
                    throw new FeedException("Transactional onReset failed for " + feed.name() + "/" + p, e);
                }
            }
            return null;
        };
        store.seek(feed.name(), partition, partitions.stream().map(p -> feed.start(p, false)).toList(), true,
            "RESET", feed.direction().startsBackward() ? "latest" : "beginning", txWork);
        pollNow();
        partitions.forEach(feed::onReset);
        List<FeedRow> paused = store.rows(List.of(feed.name())).stream()
            .filter(row -> row.pausedAt() != null && !row.isReplay() && (partition == null || partition.equals(row.partition()))).toList();
        paused.forEach(row -> store.pause(feed.name(), row.isPartition() ? row.partition() : null, false, null, null));
        if (!paused.isEmpty()) {
            pollNow();
        }
    }

    private void move(List<FeedStore.Start> to, boolean forget, String action, String detail) {
        store.seek(feed.name(), partition, to, forget, action, detail);
        pollNow();
    }

    /** Forgets every entry seen, so that those read again are handled again. Returns how many keys there were. */
    public int clearDeduplicationKeys() {
        return store.clearKeys(feed.name(), partition, true);
    }

    // -------------------------------------------------------------------------
    // Entries
    // -------------------------------------------------------------------------

    /** Allows the next failing entry to be rejected, and reads on. */
    public void skipFailing() {
        skipFailing(1);
    }

    /** Allows the next {@code count} failing entries of the feed to be rejected, and reads on. */
    public void skipFailing(int count) {
        refuseRelay("skip nothing; seek past the failing event instead");
        if (count < 1) {
            throw new IllegalArgumentException("count must be >= 1, not " + count);
        }
        store.allowSkips(feed.name(), count);
        pollNow();
    }

    /**
     * The entries that were passed by, newest first: those that failed under {@link PoisonPolicy#DEAD_LETTER}, or that
     * {@link #skipFailing()} let go. To look at the entry of one, {@linkplain #peekBackward peek backward} from its cursor.
     */
    public List<DeadLetter> deadLetters(int limit) {
        if (limit < 1) {
            throw new IllegalArgumentException("limit must be >= 1, not " + limit);
        }
        return store.deadLetters(feed.name(), partition, null, limit).stream().map(FeedStore.Letter::letter).toList();
    }

    /**
     * Reads the entry of a dead letter again and handles it, without moving the feed. It goes through the filter and the
     * deduplication like any other. The dead letter is gone once that has committed. It is handled after entries that came
     * later, so mind that if their order matters.
     *
     * @return false if there is no such dead letter
     * @throws FeedException if it fails again, or the source no longer has the entry. The dead letter stays
     */
    public boolean retryDeadLetter(long id) {
        List<FeedStore.Letter> found = store.deadLetters(feed.name(), partition, id, 1);
        if (found.isEmpty()) {
            return false;
        }
        DeadLetter letter = found.getFirst().letter();
        if (!letter.retryable()) {
            throw new IllegalStateException("The entry of dead letter " + id + " can't be read again: " + feed.source().description()
                + " is a queue, or doesn't tell the positions of its entries");
        }
        try {
            return feeds.poller().retry(feed, found.getFirst());
        } catch (Exception e) {
            throw new FeedException("Failed to handle dead letter " + id + " of " + feed.name(), e);
        }
    }

    /**
     * Retries the dead letters there are, up to 10,000 of them, oldest first. Those that fail again stay, with their new error.
     *
     * @return how many were handled
     */
    public int retryDeadLetters() {
        int handled = 0;
        for (DeadLetter letter : deadLetters(MAX_RETRIES).reversed()) {
            try {
                handled += letter.retryable() && retryDeadLetter(letter.id()) ? 1 : 0;
            } catch (FeedException e) {
                log.warn("Dead letter {} of feed {} failed again", letter.id(), feed.name(), e);
            }
            if (Thread.currentThread().isInterrupted()) {
                break;
            }
        }
        return handled;
    }

    /** Forgets a dead letter. False if there is none of that id. */
    public boolean discardDeadLetter(long id) {
        try {
            return store.takeDeadLetter(null, feed.name(), id);
        } catch (SQLException e) {
            throw new FeedException("Failed to discard dead letter " + id + " of " + feed.name(), e);
        }
    }

    /**
     * Runs entries through the feed's filter, deduplication and handler as if its source had returned them, without
     * moving its position.
     *
     * @return how many were handled
     */
    public int inject(List<E> entries) {
        refuseRelay("take no entries; append to the published feed instead");
        try {
            return entries.isEmpty() ? 0 : feeds.poller().inject(feed, one(), entries);
        } catch (RuntimeException e) {
            throw e;
        } catch (Exception e) {
            throw new FeedException("Failed to inject entries into " + feed.name(), e);
        }
    }

    private void refuseRelay(String why) {
        if (feed.isRelay()) {
            throw new UnsupportedOperationException("Feed '" + feed.name() + "' sends a published feed to a sink. Such feeds " + why);
        }
    }

    /**
     * Reads the entries after {@code from} without handling them. A feed that reads backward from
     * {@link Position#CURRENT} is peeked at backward, and so is {@link Position#LATEST} if the source can.
     */
    public PeekPage<E> peek(Position from, int max) {
        String at = one();
        FeedRow row = store.row(feed.name(), at);
        boolean backward = from.equals(Position.CURRENT) ? feed.readsBackward(row != null && row.scanned())
            : from.equals(Position.LATEST) && feed.source().supports(ReverseCursorSource.class);
        return feed.peek(at, locate(at, from), max, backward);
    }

    /** Reads the entries before {@code from}, newest first, without handling them. */
    public PeekPage<E> peekBackward(Position from, int max) {
        String at = one();
        return feed.peek(at, locate(at, from), max, true);
    }

    /**
     * Lists entries currently parked under {@link KeyErrorPolicy#PARK_KEY}, oldest first.
     */
    public List<ParkedKey> parkedKeys(int limit) {
        if (limit < 1) {
            throw new IllegalArgumentException("limit must be >= 1, not " + limit);
        }
        return store.parkedKeys(feed.name(), partition, limit);
    }

    /**
     * Discards all parked entries for {@code shardKey}, allowing future entries for that key to
     * process immediately. Returns how many parked entries were removed.
     */
    public int discardParkedKey(String shardKey) {
        Objects.requireNonNull(shardKey, "shardKey");
        return store.discardParkedKey(feed.name(), partition, shardKey);
    }

    // -------------------------------------------------------------------------
    // Replays
    // -------------------------------------------------------------------------

    /**
     * Reads part of a partition again, beside its own polls, and handles its entries anew. It waits while the feed or the
     * partition is paused.
     *
     * @return the replay's id
     */
    public String replay(Position from, Position to) {
        String id = UUID.randomUUID().toString();
        String of = one();
        FeedStore.Start replay = feed.replay(id, of, locate(of, from), locate(of, to));
        store.createReplay(replay);
        feeds.dispatcher().signal();
        return id;
    }

    /**
     * Splits {@code (from, to]} into up to {@code chunks} contiguous, non-overlapping parallel replay
     * tasks distributed across all nodes in the cluster. Requires the source to support
     * {@link io.github.khopland.tidemark.source.Splittable} when {@code chunks > 1}.
     *
     * @return the created replay chunk ids, in cursor order
     */
    public List<String> replayParallel(Position from, Position to, int chunks) {
        if (chunks < 1) {
            throw new IllegalArgumentException("chunks must be >= 1, not " + chunks);
        }
        if (chunks == 1) {
            return List.of(replay(from, to));
        }
        String baseId = UUID.randomUUID().toString();
        String of = one();
        List<FeedStore.Start> starts = feed.splitReplay(baseId, of, locate(of, from), locate(of, to), chunks);
        store.createReplays(starts);
        feeds.dispatcher().signal();
        return starts.stream()
            .map(s -> s.partition().substring(Feeds.REPLAY_LANE_PREFIX.length()))
            .toList();
    }

    /** Stops a replay. False if there is none of that id, or it has ended. */
    public boolean cancelReplay(String replayId) {
        return store.complete(feed.name(), Feeds.REPLAY_LANE_PREFIX + Objects.requireNonNull(replayId, "replayId"),
            "REPLAY_CANCEL", replayId);
    }

    /** The replays that run and those that ended in the last 30 days, newest first. */
    public List<ReplayStatus> replays() {
        return store.rows(List.of(feed.name())).stream().filter(FeedRow::isReplay).map(FeedRow::replay)
            .sorted(Comparator.comparing(ReplayStatus::createdAt).reversed()).toList();
    }

    // -------------------------------------------------------------------------
    // Status and history
    // -------------------------------------------------------------------------

    /** The feed and its partitions as they are now. A lag that the source takes more than five seconds to tell is unknown. */
    public FeedStatus status() {
        FeedStore.StatusData data = store.statusData(List.of(feed.name()));
        return Feed.statuses(List.of(feed), data.rows(), data.deadLetters(), Feed.LAG_TIMEOUT).getFirst();
    }

    /** The latest of the last 100 actions on this feed, newest first. */
    public List<FeedHistoryEntry> history(int limit) {
        if (limit < 1) {
            throw new IllegalArgumentException("limit must be >= 1, not " + limit);
        }
        return store.history(feed.name(), limit);
    }

    @Override
    public String toString() {
        return "FeedClient[" + feed.name() + (partition != null ? "/" + partition : "") + "]";
    }
}
