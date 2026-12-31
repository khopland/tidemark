package io.github.khopland.tidemark;

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;

import org.jspecify.annotations.Nullable;

/** The feed tables. Methods that take a connection run in its transaction, the others in one of their own. */
final class FeedStore {

    /** How many keys one statement deletes or goes through. */
    static final int BATCH = 5_000;

    private static final Sql ROWS = sql("rows", "which", "p.feed_name = ANY(:feeds::text[])");
    private static final Sql ROW = sql("rows", "which",
        "p.feed_name = :feed::text AND p.partition_name = :partition::text");
    private static final String MOVE = """
        UPDATE
        SET cursor_value = EXCLUDED.cursor_value, lower_cursor = EXCLUDED.lower_cursor, upper_cursor = EXCLUDED.upper_cursor,
            scanned = EXCLUDED.scanned, completed_at = NULL, version = p.version + 1""";
    private static final Sql SEEK = sql("put", "conflict", MOVE);
    private static final Sql CREATE = sql("put", "conflict",
        MOVE + " WHERE p.cursor_value IS NULL AND EXCLUDED.cursor_value IS NOT NULL");
    private static final Sql SEED = sql("put", "conflict",
        MOVE + " WHERE p.version = 0 AND p.items_ingested = 0 AND p.items_rejected = 0");
    private static final Sql NOW = sql("now");
    private static final Sql ADVANCE = sql("advance");
    private static final Sql FENCE = sql("fence");
    private static final Sql CLAIM = sql("claim");
    private static final Sql NEXT = sql("next");
    private static final Sql RENEW = sql("renew");
    private static final Sql RELEASE = sql("release");
    private static final Sql RELEASE_ALL = sql("release_all");
    private static final Sql PARK = sql("park");
    private static final Sql UNPARK = sql("unpark");
    private static final Sql WAKE = sql("wake");
    private static final Sql FAIL = sql("fail");
    private static final Sql PAUSE = sql("pause");
    private static final Sql COMPLETE = sql("complete");
    private static final Sql SKIP = sql("skip");
    private static final Sql INJECTED = sql("injected");
    private static final Sql NOTE = sql("note");
    private static final Sql HISTORY = sql("history");
    private static final Sql PRUNE_REPLAYS = sql("prune_replays");
    private static final Sql CLAIM_KEYS = sql("claim_keys");
    private static final Sql CLEAR_KEYS = sql("clear_keys");
    private static final Sql END_RUN = sql("end_run");
    private static final Sql PRUNE_KEYS = sql("prune_keys");
    private static final Sql LETTER_PUT = sql("dead_letter_put");
    private static final Sql LETTERS = sql("dead_letters");
    private static final Sql LETTER_TAKE = sql("dead_letter_take");
    private static final Sql LETTER_FAILED = sql("dead_letter_failed");
    private static final Sql LETTERS_CLEAR = sql("dead_letter_clear");
    private static final Sql LETTERS_PRUNE = sql("dead_letter_prune");
    private static final Sql LETTERS_COUNT = sql("dead_letter_count");
    private static final Sql RESET = sql("reset");
    private static final Sql PROMOTE_SHADOW = sql("promote_shadow");
    private static final Sql RATE_LIMIT_TAKE = sql("rate_limit_take");
    private static final Sql SHADOW_DIFF_PUT = sql("shadow_diff_put");
    private static final Sql SHADOW_DIFFS = sql("shadow_diffs");
    private static final Sql SHADOW_DIFF_CLEAR = sql("shadow_diff_clear");
    private static final Sql NOTIFY_WAKE = sql("notify_wake");
    private static final Sql PARKED_KEYS_CHECK = sql("parked_keys_check");
    private static final Sql PARKED_KEY_PUT = sql("parked_key_put");
    private static final Sql PARKED_KEYS_DUE = sql("parked_keys_due");
    private static final Sql PARKED_KEY_DELETE = sql("parked_key_delete");
    private static final Sql PARKED_KEY_FAILED = sql("parked_key_failed");
    private static final Sql PARKED_KEYS_LIST = sql("parked_keys_list");
    private static final Sql PARKED_KEY_DISCARD = sql("parked_key_discard");
    private static final Sql PARKED_KEY_CLEAR = sql("parked_key_clear");

    private final Db db;

    FeedStore(Db db) {
        this.db = db;
    }

    private static Sql sql(String name, String... slots) {
        return Sql.load(name, slots);
    }

    /** This store, whose statements fail once they have run for {@code timeout}, rounded up to seconds. */
    FeedStore withQueryTimeout(Duration timeout) {
        return new FeedStore(db.withQueryTimeout(timeout));
    }

    private int update(String failure, Db.Call... calls) {
        return db.auto(failure, conn -> {
            try (Db.Results results = db.run(conn, List.of(calls))) {
                return results.count();
            }
        });
    }

    Instant now() {
        return db.auto("read the database clock", db::now);
    }

    // -------------------------------------------------------------------------
    // Feeds, partitions and replays
    // -------------------------------------------------------------------------

    /** A row to create or move; {@code pause} is why a new one starts paused. */
    record Start(
        String feed,
        String partition,
        @Nullable String cursor,
        @Nullable String lower,
        @Nullable String upper,
        boolean scanned,
        @Nullable String replayOf,
        @Nullable String pause
    ) {
        static Start feed(String feed, boolean paused) {
            return new Start(feed, "", null, null, null, false, null, paused ? "Started paused" : null);
        }
    }

    private Db.Call put(Sql sql, List<Start> rows) {
        return db.sql(sql).column("feeds", rows, Start::feed).column("partitions", rows, Start::partition)
            .column("cursors", rows, Start::cursor).column("lowers", rows, Start::lower).column("uppers", rows, Start::upper)
            .column("scanned", rows, Start::scanned).column("replays", rows, Start::replayOf)
            .column("pauses", rows, Start::pause);
    }

    /** Creates the rows that are missing. Returns how many rows were created or initialized. */
    int create(List<Start> rows) {
        return rows.isEmpty() ? 0 : update("register " + rows, put(CREATE, rows));
    }

    /** Seeds untouched partitions ({@code version = 1} with zero processed items), advancing {@code version} to 2. */
    int seed(String feed, @Nullable String partition, List<Start> rows, String detail) {
        if (rows.isEmpty()) {
            return 0;
        }
        int seeded = update("seed " + feed, put(SEED, rows));
        if (seeded > 0) {
            update("seed " + feed, note(feed, partition, "SEED", detail));
        }
        return seeded;
    }

    /** Creates a replay, which is due at once. */
    void createReplay(Start replay) {
        createReplays(List.of(replay));
    }

    /** Creates one or more parallel replay chunks atomically, all due at once. */
    void createReplays(List<Start> replays) {
        if (replays.isEmpty()) {
            return;
        }
        Start first = replays.getFirst();
        Start last = replays.getLast();
        String label = replays.size() == 1
            ? first.partition().substring(Feeds.REPLAY_LANE_PREFIX.length())
            : replays.size() + " chunks";
        update("create replay of " + first.feed(), put(CREATE, replays),
            note(first.feed(), first.replayOf(), "REPLAY_START", label + " [" + first.cursor() + " .. " + last.upper() + "]"));
    }

    /** Of each feed its own row first, then its partitions and replays. */
    List<FeedRow> rows(List<String> feeds) {
        return db.auto("read feeds " + feeds, conn -> db.sql(ROWS).set("feeds", feeds).list(conn, FeedRow::of));
    }

    /** The rows of feeds, how many dead letters each has, and the clock of the database. */
    record StatusData(Instant now, List<FeedRow> rows, Map<String, Long> deadLetters) {}

    /** Reads all of it in one round trip. */
    StatusData statusData(List<String> feeds) {
        return db.auto("read status of feeds " + feeds, conn -> {
            try (Db.Results results = db.run(conn, List.of(
                    db.sql(NOW), db.sql(ROWS).set("feeds", feeds), db.sql(LETTERS_COUNT).set("feeds", feeds)))) {
                Instant now = results.list(rs -> Db.time(rs, "now")).getFirst();
                List<FeedRow> rows = results.list(FeedRow::of);
                Map<String, Long> counts = new HashMap<>();
                results.list(rs -> counts.put(rs.getString("feed_name"), rs.getLong("letters")) == null);
                return new StatusData(now, rows, counts);
            }
        });
    }

    @Nullable FeedRow row(String feed, String partition) {
        return db.<@Nullable FeedRow>auto("read " + feed + "/" + partition,
            conn -> db.sql(ROW).set("feed", feed).set("partition", partition).one(conn, FeedRow::of));
    }

    /**
     * Moves partitions, as {@code action} in the history of {@code partition}, or of the feed if null. That ends a run.
     *
     * @param forget the lasting deduplication keys too, and the dead letters, as everything is read again
     */
    void seek(String feed, @Nullable String partition, List<Start> to, boolean forget, String action, String detail) {
        seek(feed, partition, to, forget, action, detail, null);
    }

    /** Moves partitions and optionally runs {@code txCallback} in the same transaction. */
    void seek(
        String feed, @Nullable String partition, List<Start> to, boolean forget, String action, String detail,
        Db.@Nullable Work<@Nullable Void> txCallback
    ) {
        List<Db.Call> calls = new ArrayList<>(List.of(put(SEEK, to), clear(feed, partition, forget), note(feed, partition, action, detail)));
        if (forget) {
            calls.add(db.sql(LETTERS_CLEAR).set("feed", feed).set("partition", partition));
            calls.add(db.sql(PARKED_KEY_CLEAR).set("feed", feed).set("partition", partition));
        }
        if (txCallback == null) {
            update("seek " + feed, calls.toArray(Db.Call[]::new));
            return;
        }
        db.inTx("seek " + feed, conn -> {
            try (Db.Results _ = db.run(conn, calls)) {
                // statements applied inside the same transaction
            }
            txCallback.run(conn);
            return null;
        });
    }

    /** Promotes a shadow feed to live across all nodes, disabling dry-run rollback and resuming it. */
    void promoteShadow(String shadowFeed, @Nullable String baselineFeed, String by) {
        String detail = baselineFeed != null ? by + ": promoted over " + baselineFeed : by + ": promoted";
        update("promote shadow " + shadowFeed,
            db.sql(PROMOTE_SHADOW).set("feed", shadowFeed),
            note(shadowFeed, null, "PROMOTE_SHADOW", detail));
    }

    void pause(String feed, @Nullable String partition, boolean paused, @Nullable String reason, @Nullable String by) {
        String detail = reason != null && by != null ? by + ": " + reason : reason != null ? reason : by;
        update((paused ? "pause " : "resume ") + feed,
            db.sql(PAUSE).set("feed", feed).set("partition", Objects.requireNonNullElse(partition, "")).set("paused", paused)
                .set("reason", paused ? reason : null).set("by", paused ? by : null),
            note(feed, partition, paused ? "PAUSE" : "RESUME", paused ? detail : null));
    }

    /** Ends a partition, a replay or, if null, all partitions of the feed. False if there was none to end. */
    boolean complete(String feed, @Nullable String partition, String action, @Nullable String detail) {
        boolean ended = update("complete " + feed,
            db.sql(COMPLETE).set("feed", feed).set("partition", Objects.requireNonNullElse(partition, ""))) > 0;
        if (ended) {
            update("complete " + feed, note(feed,
                partition != null && partition.startsWith(Feeds.REPLAY_LANE_PREFIX) ? null : partition, action, detail));
        }
        return ended;
    }

    private Db.Call note(String feed, @Nullable String partition, String action, @Nullable String detail) {
        return db.sql(NOTE).set("feed", feed).set("partition", partition).set("action", action).set("detail", detail);
    }

    List<FeedHistoryEntry> history(String feed, int limit) {
        return db.auto("read the history of " + feed, conn -> db.sql(HISTORY).set("feed", feed).set("limit", limit).list(conn,
            rs -> new FeedHistoryEntry(rs.getLong("id"), feed, rs.getString("partition_name"), rs.getString("action"),
                rs.getString("detail"), Db.time(rs, "occurred_at"))));
    }

    // -------------------------------------------------------------------------
    // Polls
    // -------------------------------------------------------------------------

    /** A partition or replay that was taken, and the lease it has. */
    record Claimed(UUID lease, FeedRow row) {}

    /** What was taken, and in how many microseconds something of each feed is due next, if anything is. */
    record Claims(List<Claimed> taken, Map<String, Long> next) {}

    /** Takes what is due, of each feed up to as many as {@code rooms} says. */
    Claims claim(Map<String, Integer> rooms, Duration lease) {
        List<String> feeds = List.copyOf(rooms.keySet());
        List<Db.Call> calls = List.of(db.asyncCommit(),
            db.sql(CLAIM).set("feeds", feeds).column("rooms", feeds, rooms::get).set("lease_us", micros(lease)),
            db.sql(NEXT).set("feeds", feeds));
        return db.auto("take what is due", conn -> {
            try (Db.Results results = db.run(conn, calls)) {
                results.skip();
                List<Claimed> taken = results.list(rs -> new Claimed(rs.getObject("lease_id", UUID.class), FeedRow.of(rs)));
                Map<String, Long> next = new HashMap<>();
                results.list(rs -> next.put(rs.getString("feed_name"), rs.getLong("wait_us")) == null);
                return new Claims(taken, next);
            }
        });
    }

    /** Renews the leases on these rows, and returns those that were still held. */
    Set<UUID> renew(Map<UUID, Long> rows, Duration lease) {
        return db.auto("renew leases", conn -> {
            try (Db.Results results = db.run(conn, List.of(db.asyncCommit(),
                    db.sql(RENEW).set("leases", rows.keySet()).set("ids", rows.values()).set("lease_us", micros(lease))))) {
                results.skip();
                return new HashSet<>(results.list(rs -> rs.getObject("lease_id", UUID.class)));
            }
        });
    }

    /** Ends a turn, which does nothing if its lease was taken over. */
    void end(FeedRow row, UUID lease, TurnEnd end) {
        Db.Call call = switch (end) {
            case TurnEnd.Release release -> db.sql(RELEASE).set("version", row.version()).set("polled", release.polled())
                .set("delay_us", micros(release.delay()));
            case TurnEnd.Fail fail -> db.sql(FAIL).set("error", fail.error()).set("delay_us", micros(fail.delay()));
            case TurnEnd.Park _ -> db.sql(PARK);
        };
        update("give back " + row.feed() + "/" + row.partition(), db.asyncCommit(), call.set("id", row.id()).set("lease", lease));
    }

    /** A turn that ended without a failure, and the row as it was then. */
    record Ended(FeedRow row, UUID lease, TurnEnd.Release end) {}

    /** Ends several turns, and returns in how long each partition is due by its lease. Those that are lost or locked are left out. */
    Map<UUID, Duration> endAll(List<Ended> turns) {
        List<Db.Call> calls = List.of(db.asyncCommit(), db.sql(RELEASE_ALL)
            .column("ids", turns, turn -> turn.row().id()).column("leases", turns, Ended::lease)
            .column("versions", turns, turn -> turn.row().version()).column("polled", turns, turn -> turn.end().polled())
            .column("delays_us", turns, turn -> micros(turn.end().delay())));
        return db.auto("give back " + turns.size() + " partitions", conn -> {
            try (Db.Results results = db.run(conn, calls)) {
                results.skip();
                Map<UUID, Duration> due = new HashMap<>();
                results.list(rs -> due.put(rs.getObject("lease_id", UUID.class), Duration.of(rs.getLong("wait_us"), ChronoUnit.MICROS)) == null);
                return due;
            }
        });
    }

    /** Makes partitions that were parked due, as their source has them again. */
    void unpark(String feed, Collection<String> partitions) {
        update("start reading some partitions of " + feed, db.sql(UNPARK).set("feed", feed).set("partitions", partitions));
    }

    /** Makes all partitions and replays of feeds due, or if {@code partition} isn't null that one and its replays. */
    void wake(Collection<String> feeds, @Nullable String partition) {
        update("wake " + feeds, db.sql(WAKE).set("feeds", feeds).set("partition", partition));
    }

    /** A row that was moved, and in how long it is due if that also gave it back. */
    record Moved(FeedRow row, @Nullable Duration due) {}

    /**
     * Moves {@code row} to where {@code step} leaves it, or returns null if it changed or was paused in the meantime.
     *
     * @param conn     a transaction, or null for one of its own
     * @param lease    what the row has to be taken with still
     * @param healthy  whether the page was handled to its end
     * @param durable  whether the transaction may not be lost in a crash
     * @param giveBack null to keep the lease, or else after how long the partition is read again
     */
    @Nullable Moved advance(
        @Nullable Connection conn, FeedRow row, UUID lease, FeedStep<?> step, int ingested, int rejected, boolean healthy,
        boolean durable, @Nullable Duration giveBack
    ) throws SQLException {
        List<Db.Call> calls = new ArrayList<>(3);
        calls.add(db.sql(ADVANCE).set("id", row.id()).set("version", row.version()).set("lease", lease)
            .set("cursor", step.cursor()).set("lower", step.lower()).set("upper", step.upper())
            .set("scanned", step.scanned()).set("completed", step.completed())
            .set("ingested", ingested).set("rejected", rejected).set("healthy", healthy)
            .set("give_back", giveBack != null).set("delay_us", giveBack != null ? micros(giveBack) : 0L));
        if (!durable) {
            calls.add(db.asyncCommit());
        }
        if (step.runEnded()) {
            calls.add(endRun(row.id(), row.version() + 1, lease));
        }
        Db.Work<@Nullable Moved> work = c -> {
            try (Db.Results results = db.run(c, calls)) {
                List<Moved> moved = results.list(rs -> new Moved(FeedRow.of(rs),
                    giveBack != null ? Duration.of(rs.getLong("wait_us"), ChronoUnit.MICROS) : null));
                return moved.isEmpty() ? null : moved.getFirst();
            }
        };
        return conn != null ? work.run(conn)
            : db.<@Nullable Moved>auto("advance " + row.feed() + "/" + row.partition(), work);
    }

    /** Whether the turn may still move the partition. If so, nobody else can until the transaction of {@code conn} ends. */
    boolean fence(Connection conn, FeedRow row, UUID lease) throws SQLException {
        return db.sql(FENCE).set("id", row.id()).set("version", row.version()).set("lease", lease)
            .one(conn, rs -> rs.getLong("id")) != null;
    }

    /** Lets {@code count} more failing entries of the feed be rejected. */
    void allowSkips(String feed, int count) {
        update("allow failing entries of " + feed + " to be skipped", db.sql(SKIP).set("feed", feed).set("count", count),
            note(feed, null, "SKIP_FAILING", Integer.toString(count)));
    }

    /**
     * Spends allowed skips on these failures. False if they were spent elsewhere in the meantime. This locks the feed's
     * row, so it is left to the end of the transaction, after the handler, which may operate the feed itself.
     */
    boolean takeSkips(Connection conn, FeedRow row, List<String> failures) throws SQLException {
        try (Db.Results results = db.run(conn, List.of(
                db.sql(SKIP).set("feed", row.feed()).set("count", -failures.size()),
                note(row.feed(), row.reads(), "SKIPPED_FAILING", String.join("\n", failures))))) {
            return results.count() > 0;
        }
    }

    /** Counts entries that were handled without moving the partition, as {@code action} in its history. */
    void injected(Connection conn, FeedRow row, int count, String action, String detail) throws SQLException {
        db.run(conn, List.of(db.sql(INJECTED).set("id", row.id()).set("count", count),
            note(row.feed(), row.partition(), action, detail))).close();
    }

    // -------------------------------------------------------------------------
    // Dead letters
    // -------------------------------------------------------------------------

    /** A dead letter, and where to read forward from to find its entry, or null to read backward from its cursor. */
    record Letter(DeadLetter letter, @Nullable String before) {}

    void putDeadLetter(Connection conn, FeedRow row, @Nullable String before, @Nullable String cursor, String error) throws SQLException {
        db.sql(LETTER_PUT).set("feed", row.feed()).set("partition", row.reads()).set("before", before).set("cursor", cursor)
            .set("error", error).update(conn);
    }

    /** The newest, of one partition or of all if null; or only the one with {@code id}. */
    List<Letter> deadLetters(String feed, @Nullable String partition, @Nullable Long id, int limit) {
        return db.auto("read the dead letters of " + feed, conn ->
            db.sql(LETTERS).set("feed", feed).set("partition", partition).set("id", id).set("limit", limit).list(conn, rs ->
                new Letter(new DeadLetter(rs.getLong("id"), feed, rs.getString("partition_name"), rs.getString("cursor_value"),
                    rs.getString("error"), Db.time(rs, "failed_at")), rs.getString("before_cursor"))));
    }

    /** Deletes a dead letter in {@code conn}'s transaction, or in one of its own if it is null. False if there is none. */
    boolean takeDeadLetter(@Nullable Connection conn, String feed, long id) throws SQLException {
        Db.Call call = db.sql(LETTER_TAKE).set("feed", feed).set("id", id);
        return (conn != null ? call.update(conn) : update("discard a dead letter of " + feed, call)) > 0;
    }

    void deadLetterFailed(String feed, long id, String error) {
        update("note why a dead letter of " + feed + " failed", db.sql(LETTER_FAILED).set("id", id).set("error", error));
    }

    /** How many there are of each feed that has any. */
    Map<String, Long> countDeadLetters(List<String> feeds) {
        return db.auto("count dead letters", conn -> {
            Map<String, Long> counts = new HashMap<>();
            db.sql(LETTERS_COUNT).set("feeds", feeds).list(conn, rs -> counts.put(rs.getString("feed_name"), rs.getLong("letters")) == null);
            return counts;
        });
    }

    void pruneDeadLetters() {
        update("delete old dead letters", db.sql(LETTERS_PRUNE));
    }

    // -------------------------------------------------------------------------
    // Deduplication keys
    // -------------------------------------------------------------------------

    /**
     * Claims keys of a partition and returns those that nobody claimed before.
     *
     * @param refresh how long after it was last seen a key is noted as seen again, or null for keys of this run only
     */
    Set<String> claimKeys(Connection conn, FeedRow row, Collection<String> keys, @Nullable Duration refresh) throws SQLException {
        return new HashSet<>(db.sql(CLAIM_KEYS).set("scope", refresh != null ? row.id() : -row.id()).set("keys", keys)
            .set("refresh_us", micros(refresh != null ? refresh : Duration.ofDays(36_500)))
            .list(conn, rs -> rs.getString(1)));
    }

    /** Forgets the keys of the current run. */
    void endRun(FeedRow row, UUID lease) {
        update("forget the keys of a run of " + row.feed(), endRun(row.id(), row.version(), lease));
    }

    private Db.Call endRun(long id, long version, UUID lease) {
        return db.sql(END_RUN).set("id", id).set("version", version).set("lease", lease);
    }

    /** Forgets the keys of the current run of a partition, or of all if null, and the lasting ones too if {@code all}. */
    int clearKeys(String feed, @Nullable String partition, boolean all) {
        return update("clear deduplication keys of " + feed, clear(feed, partition, all));
    }

    private Db.Call clear(String feed, @Nullable String partition, boolean all) {
        return db.sql(CLEAR_KEYS).set("feed", feed).set("partition", partition).set("all", all);
    }

    /**
     * Deletes keys of a partition last seen longer ago than {@code retention}, among the next {@value #BATCH} after
     * {@code after}. Returns where to go on, or null at the end.
     */
    @Nullable String pruneKeys(FeedRow row, String after, Duration retention) {
        return db.<@Nullable String>auto("delete old deduplication keys of " + row.feed(), conn ->
            db.sql(PRUNE_KEYS).set("scope", row.id()).set("after", after).set("limit", BATCH)
                .set("retention_us", micros(retention)).one(conn, rs -> rs.getString(1)));
    }

    void pruneReplays() {
        update("delete old replays", db.sql(PRUNE_REPLAYS));
    }

    private static long micros(Duration duration) {
        return duration.toNanos() / 1_000;
    }

    /** Test support: deletes everything. */
    void reset() {
        update("reset the feeds", db.sql(RESET));
    }

    // -------------------------------------------------------------------------
    // Cluster rate limits, shadow diffs & LISTEN/NOTIFY wakeups
    // -------------------------------------------------------------------------

    record RateLimitDecision(boolean allowed, Duration retryAfter) {}

    /**
     * Atomically attempts to acquire 1 permit from the feed's Postgres token bucket. That doesn't wait for the disk, as a crash
     * can only bring back the permits of the last moment.
     */
    RateLimitDecision takeRateLimit(String feed, FeedSpec.RateLimit limit) {
        long capacityMilli = Math.max(1_000L, (long) limit.permits() * 1_000L);
        double perSec = (double) limit.permits() / (limit.period().toNanos() / 1_000_000_000.0);
        long ratePerSecMilli = Math.max(1L, Math.round(perSec * 1_000.0));
        return db.auto("check rate limit for " + feed, conn -> {
            try (Db.Results results = db.run(conn, List.of(db.asyncCommit(), db.sql(RATE_LIMIT_TAKE)
                    .set("feed", feed)
                    .set("capacity_milli", capacityMilli)
                    .set("rate_per_sec_milli", ratePerSecMilli)))) {
                results.skip();
                List<RateLimitDecision> decisions = results.list(rs ->
                    new RateLimitDecision(rs.getBoolean("allowed"), Duration.ofMillis(rs.getLong("retry_after_ms"))));
                return decisions.isEmpty() ? new RateLimitDecision(true, Duration.ZERO) : decisions.getFirst();
            }
        });
    }

    void putShadowDiff(
        String shadow, String baseline, String partition, @Nullable String cursor,
        String baselineHash, String shadowHash, @Nullable String detail
    ) {
        update("record shadow diff for " + shadow, db.sql(SHADOW_DIFF_PUT)
            .set("shadow", shadow).set("baseline", baseline).set("partition", partition)
            .set("cursor", cursor).set("baseline_hash", baselineHash).set("shadow_hash", shadowHash).set("detail", detail));
    }

    List<ShadowDiff> shadowDiffs(String shadow, int limit) {
        return db.auto("read shadow diffs for " + shadow, conn -> db.sql(SHADOW_DIFFS)
            .set("shadow", shadow).set("limit", limit)
            .list(conn, rs -> new ShadowDiff(
                rs.getLong("id"), rs.getString("shadow_feed"), rs.getString("baseline_feed"),
                rs.getString("partition_name"), rs.getString("cursor_value"),
                rs.getString("baseline_hash"), rs.getString("shadow_hash"),
                rs.getString("detail"), Db.time(rs, "detected_at"))));
    }

    void clearShadowDiffs(String shadow) {
        update("clear shadow diffs for " + shadow, db.sql(SHADOW_DIFF_CLEAR).set("shadow", shadow));
    }

    void notifyWake(String channel, String payload) {
        db.auto("notify wake on " + channel, conn -> {
            db.sql(NOTIFY_WAKE).set("channel", channel).set("payload", payload).one(conn, _ -> Boolean.TRUE);
            return null;
        });
    }

    // -------------------------------------------------------------------------
    // Per-key parking (KeyErrorPolicy.PARK_KEY)
    // -------------------------------------------------------------------------

    Set<String> activeParkedKeys(String feed, String partition, Collection<String> keys) {
        if (keys.isEmpty()) {
            return Set.of();
        }
        return db.auto("check parked keys for " + feed, conn -> new HashSet<>(
            db.sql(PARKED_KEYS_CHECK)
                .set("feed", feed)
                .set("partition", partition)
                .set("keys", keys)
                .list(conn, rs -> rs.getString("shard_key"))));
    }

    void putParkedKey(
        Connection conn, FeedRow row, String shardKey, @Nullable String beforeCursor, @Nullable String cursor,
        String error, Duration retryAfter
    ) throws SQLException {
        db.sql(PARKED_KEY_PUT)
            .set("feed", row.feed())
            .set("partition", row.reads())
            .set("shard_key", shardKey)
            .set("before_cursor", beforeCursor)
            .set("cursor_value", cursor)
            .set("error", error)
            .set("retry_us", micros(retryAfter))
            .update(conn);
    }

    List<ParkedKey> dueParkedKeys(String feed, String partition, int limit) {
        return db.auto("read due parked keys for " + feed, conn -> db.sql(PARKED_KEYS_DUE)
            .set("feed", feed)
            .set("partition", partition)
            .set("limit", limit)
            .list(conn, FeedStore::parkedKey));
    }

    boolean deleteParkedKey(Connection conn, String feed, long id) throws SQLException {
        return db.sql(PARKED_KEY_DELETE).set("feed", feed).set("id", id).update(conn) > 0;
    }

    void parkedKeyFailed(FeedRow row, UUID lease, String shardKey, String error, Duration retryAfter) {
        update("record parked key failure for " + row.feed() + "/" + shardKey, db.sql(PARKED_KEY_FAILED)
            .set("id", row.id())
            .set("lease", lease)
            .set("feed", row.feed())
            .set("partition", row.partition())
            .set("shard_key", shardKey)
            .set("error", error)
            .set("retry_us", micros(retryAfter)));
    }

    List<ParkedKey> parkedKeys(String feed, @Nullable String partition, int limit) {
        return db.auto("list parked keys for " + feed, conn -> db.sql(PARKED_KEYS_LIST)
            .set("feed", feed)
            .set("partition", partition)
            .set("limit", limit)
            .list(conn, FeedStore::parkedKey));
    }

    int discardParkedKey(String feed, @Nullable String partition, String shardKey) {
        return update("discard parked key " + shardKey + " on " + feed, db.sql(PARKED_KEY_DISCARD)
            .set("feed", feed)
            .set("partition", partition)
            .set("shard_key", shardKey));
    }

    void clearParkedKeys(String feed, @Nullable String partition) {
        update("clear parked keys for " + feed, db.sql(PARKED_KEY_CLEAR)
            .set("feed", feed)
            .set("partition", partition));
    }

    private static ParkedKey parkedKey(ResultSet rs) throws SQLException {
        return new ParkedKey(
            rs.getLong("id"),
            rs.getString("feed_name"),
            rs.getString("partition_name"),
            rs.getString("shard_key"),
            rs.getString("before_cursor"),
            rs.getString("cursor_value"),
            rs.getString("error"),
            rs.getInt("attempts"),
            Db.time(rs, "parked_at"),
            Db.time(rs, "next_retry_at"));
    }
}
