package io.github.khopland.tidemark.sql;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.regex.Pattern;
import javax.sql.DataSource;

import io.github.khopland.tidemark.source.Bounded;
import io.github.khopland.tidemark.source.CursorCodec;
import io.github.khopland.tidemark.source.Lag;
import io.github.khopland.tidemark.source.Page;
import io.github.khopland.tidemark.source.ReverseCursorSource;
import io.github.khopland.tidemark.source.Splittable;

import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Polls a table in Postgres by a {@code bigint} cursor column whose values grow, such as an identity column.
 *
 * <p>Each read takes the rows after the cursor and moves the cursor past the last one, so a row that commits later with a
 * value below the cursor would never be read. Identity columns do that when several transactions insert at once: one takes 41,
 * another takes 42 and commits first. A read therefore stops at the highest value there was when it looked, and only gives
 * rows once every transaction that was writing to the table then has ended. It blocks no writer, but a transaction that writes
 * to the table and stays open holds the feed back until it ends.
 *
 * <p><strong>That works only if the {@code INSERT} itself takes the value</strong>, as with an identity or {@code serial}
 * column. A value taken before it can still be skipped: one that the application asks a sequence for first, as Hibernate does with
 * {@code GenerationType.SEQUENCE}, or one from a sequence with a {@code CACHE} above 1. It also needs the table itself on the
 * primary, not a view, a foreign table or a standby. If the values are known to commit in order, because there is a single writer
 * or writers that hold a lock, {@link #commitOrdered()} reads without looking for writers. For a transactional outbox, a
 * {@link io.github.khopland.tidemark.PublishedFeed} has none of these limits.
 *
 * <p>A row is read once, when the cursor passes it. What is changed in it afterwards isn't seen.
 *
 * <pre>{@code
 * FeedSpec<JdbcRow<String>> legacyOutbox = FeedSpec.named("legacy-outbox")
 *     .from(JdbcFeedSource.table(dataSource, "legacy_events", "id", rs -> rs.getString("payload")))
 *     .forEach((entry, ctx) -> importEvent(ctx.connection(), entry.value().cursor(), entry.value().value()));
 * }</pre>
 */
public final class JdbcFeedSource<E> implements ReverseCursorSource<JdbcRow<E>, Long>, Bounded<JdbcRow<E>, Long>,
    Lag<Long>, Splittable<Long> {

    @FunctionalInterface
    public interface RowMapper<E> {
        E map(ResultSet rs) throws SQLException;
    }

    private static final Logger log = LoggerFactory.getLogger(JdbcFeedSource.class);
    /** How long a read waits for others to end their transactions. After that it leaves their rows to the next poll. */
    private static final Duration SETTLE = Duration.ofSeconds(1);
    private static final long SETTLE_STEP_MILLIS = 10;
    /** A transaction that holds the feed back for longer than this is worth a warning. */
    private static final Duration LONG = Duration.ofMinutes(1);
    /** What a prepared transaction is called, instead of what it was called before. */
    private static final String PREPARED = "-1/";
    private static final String NAME = "[A-Za-z_][A-Za-z0-9_]*";
    /** A table, perhaps in a schema, perhaps with an alias. */
    private static final Pattern TABLE = Pattern.compile(NAME + "(\\." + NAME + ")?( +([Aa][Ss] +)?" + NAME + ")?");
    /** A column, perhaps of a table or an alias, perhaps in a schema. */
    private static final Pattern COLUMN = Pattern.compile("(" + NAME + "\\.){0,2}" + NAME);
    /** What the cursor column is selected as, whatever its own name is and whatever else is selected. */
    private static final String CURSOR = "tidemark_cursor";

    private final DataSource dataSource;
    private final String table;
    private final String column;
    private final RowMapper<E> mapper;
    private final String columns;
    private final String filter;
    private final Duration lagTimeout;
    private final boolean commitOrdered;
    /** No row up to this value can appear any more. */
    private long settled = Long.MIN_VALUE;
    private @Nullable Unsettled unsettled;

    /**
     * Values that rows can still appear below.
     *
     * @param highest the highest value there was
     * @param writers the transactions that were writing to the table after that was read, and haven't ended
     * @param since   when, as {@link System#nanoTime()}
     * @param warned  whether the log says so
     */
    private record Unsettled(long highest, Set<String> writers, long since, boolean warned) {}

    private JdbcFeedSource(DataSource dataSource, String table, String column, RowMapper<E> mapper, String columns, String filter,
                           Duration lagTimeout, boolean commitOrdered) {
        this.dataSource = Objects.requireNonNull(dataSource, "dataSource");
        this.table = check(TABLE, table, "table");
        this.column = check(COLUMN, column, "cursorColumn");
        this.mapper = Objects.requireNonNull(mapper, "mapper");
        this.columns = columns;
        this.filter = filter;
        this.lagTimeout = lagTimeout;
        this.commitOrdered = commitOrdered;
        if (columns.isBlank() || filter.isBlank() || !lagTimeout.isPositive()) {
            throw new IllegalArgumentException("select and where must not be blank, and lagTimeout must be > 0");
        }
    }

    private static String check(Pattern pattern, String name, String label) {
        if (!pattern.matcher(Objects.requireNonNull(name, label)).matches()) {
            throw new IllegalArgumentException("Invalid SQL " + label + " identifier: '" + name + "'");
        }
        return name;
    }

    /**
     * Reads every row and column of a table.
     *
     * @param table        the table, with its schema and an alias if need be: {@code app.events e}
     * @param cursorColumn the column, whose value the {@code INSERT} must take, qualified if need be: {@code e.id}
     */
    public static <E> JdbcFeedSource<E> table(DataSource dataSource, String table, String cursorColumn, RowMapper<E> mapper) {
        return new JdbcFeedSource<>(dataSource, table, cursorColumn, mapper, "*", "TRUE", Duration.ofSeconds(5), false);
    }

    /** This source reading these comma-separated columns only. The cursor column is selected after them in any case. */
    public JdbcFeedSource<E> select(String columns) {
        return new JdbcFeedSource<>(dataSource, table, column, mapper, columns, filter, lagTimeout, commitOrdered);
    }

    /**
     * This source reading the rows only that match a SQL predicate. A row that comes to match it after the cursor has passed is
     * not read, so it should be about what doesn't change.
     */
    public JdbcFeedSource<E> where(String predicate) {
        return new JdbcFeedSource<>(dataSource, table, column, mapper, columns, predicate, lagTimeout, commitOrdered);
    }

    /**
     * This source taking it that rows commit in the order of the cursor column, so that it needn't look for transactions that are
     * writing to the table. Also for a view, a foreign table or a standby, where it can't. If they don't commit in that order, rows
     * are skipped and nothing says so.
     */
    public JdbcFeedSource<E> commitOrdered() {
        return new JdbcFeedSource<>(dataSource, table, column, mapper, columns, filter, lagTimeout, true);
    }

    /**
     * This source with another limit on how long counting the rows a partition is behind may take, rounded up to whole
     * seconds: 5 seconds unless set. The lag is shown as unknown if it takes longer.
     */
    public JdbcFeedSource<E> lagTimeout(Duration timeout) {
        return new JdbcFeedSource<>(dataSource, table, column, mapper, columns, filter, timeout, commitOrdered);
    }

    @Override
    public String description() {
        return "SQL table " + table + " (" + column + ")";
    }

    @Override
    public CursorCodec<Long> cursors() {
        return CursorCodec.number();
    }

    /** Below every value the cursor column can have, 0 and negative ones too. */
    @Override
    public Long beginning(String partition) {
        return Long.MIN_VALUE;
    }

    @Override
    public Page<JdbcRow<E>, Long> read(String partition, Long cursor, int max) throws SQLException, InterruptedException {
        List<JdbcRow<E>> rows = List.of();
        long upto = settled();
        if (cursor < upto) {
            rows = forward(cursor, upto, max);
        }
        if (rows.size() <= max && !commitOrdered) {
            long further = settle();
            rows = further > Math.max(cursor, upto) ? forward(cursor, further, max) : rows;
        }
        boolean more = rows.size() > max;
        List<JdbcRow<E>> page = more ? rows.subList(0, max) : rows;
        return page.isEmpty() ? Page.empty(cursor) : Page.of(page, page.getLast().cursor(), more);
    }

    private List<JdbcRow<E>> forward(long after, long upto, int max) throws SQLException {
        return rows("{c} > ? AND {c} <= ? ORDER BY {c}", after, upto, max);
    }

    private synchronized long settled() {
        return commitOrdered ? Long.MAX_VALUE : settled;
    }

    /**
     * Moves {@link #settled} up to the highest value there is, once those have ended that can still commit rows below it. An
     * {@code INSERT} locks the table before it takes a value, and until its transaction ends. So whoever has taken a value
     * below one that is seen holds that lock, or has ended, and then the next statement sees the row. Those who come later take
     * higher values. What isn't settled in time is remembered, so that a table that somebody always writes to moves on too.
     */
    private synchronized long settle() throws SQLException, InterruptedException {
        long start = System.nanoTime();
        boolean remembered = unsettled != null;
        while (true) {
            Unsettled now = unsettled;
            if (now == null) {
                long highest = highest("TRUE");
                if (highest <= settled) {
                    return settled;
                }
                now = new Unsettled(highest, writers(), System.nanoTime(), false);
            } else {
                Set<String> left = writers();
                Set<String> before = now.writers;
                left.removeIf(writer -> !before.contains(writer) && !writer.startsWith(PREPARED)); // it may be one of them
                now = new Unsettled(now.highest, left, now.since, now.warned);
            }
            if (now.writers.isEmpty()) {
                settled = now.highest;
                unsettled = null;
                if (!remembered) {
                    return settled;
                }
                remembered = false; // there may be more since then
                continue;
            }
            if (!now.warned && System.nanoTime() - now.since > LONG.toNanos()) {
                log.warn("Rows of {} up to {} {} wait for transactions that have written to the table and are still open: {}"
                    + " (virtualtransaction in pg_locks)", table, column, now.highest, now.writers);
                now = new Unsettled(now.highest, now.writers, now.since, true);
            }
            unsettled = now;
            if (System.nanoTime() - start > SETTLE.toNanos()) {
                return settled;
            }
            Thread.sleep(SETTLE_STEP_MILLIS);
        }
    }

    /** The transactions that write to the table, or to a partition of it or a table that inherits it. */
    private Set<String> writers() throws SQLException {
        String name = table.split(" ", 2)[0];
        Set<String> writers = new HashSet<>();
        query("""
            WITH RECURSIVE tables(id) AS (
                SELECT '%s'::regclass::oid
                UNION
                SELECT i.inhrelid FROM pg_inherits i JOIN tables t ON i.inhparent = t.id
            )
            SELECT c.relkind IN ('r', 'p') AND NOT pg_is_in_recovery() AS known, l.virtualtransaction
            FROM pg_class c
            LEFT JOIN pg_locks l ON l.locktype = 'relation' AND l.mode = 'RowExclusiveLock' AND l.granted
                AND l.database = (SELECT d.oid FROM pg_database d WHERE d.datname = current_database())
                AND l.relation IN (SELECT t.id FROM tables t)
            WHERE c.oid = '%s'::regclass""".formatted(name, name), 0, rs -> {
                if (!rs.getBoolean("known")) {
                    throw new IllegalStateException("Can't tell who is writing to " + name + ", as it isn't a table on the primary, so rows"
                        + " could be skipped. Read the table there, or use commitOrdered() if its rows commit in the order of " + column);
                }
                String writer = rs.getString("virtualtransaction");
                return writer != null && writers.add(writer);
            });
        return writers;
    }

    private long highest(String condition) throws SQLException {
        return query("SELECT COALESCE(MAX(" + column + "), " + Long.MIN_VALUE + ") FROM " + table + " WHERE " + condition, 0,
            rs -> rs.getLong(1)).getFirst();
    }

    @Override
    public Page<JdbcRow<E>, Long> readBackward(String partition, Long cursor, @Nullable Long stopAfter, int max) throws SQLException {
        long stop = stopAfter != null ? stopAfter : Long.MIN_VALUE;
        if (cursor <= stop) {
            return Page.empty(stop);
        }
        List<JdbcRow<E>> rows = rows("{c} > ? AND {c} <= ? ORDER BY {c} DESC", stop, cursor, max);
        if (rows.size() <= max) {
            return rows.isEmpty() ? Page.empty(stopAfter != null ? stop : cursor)
                : Page.last(rows, stopAfter != null ? stop : rows.getLast().cursor() - 1);
        }
        List<JdbcRow<E>> page = rows.subList(0, max);
        return Page.more(page, page.getLast().cursor() - 1);
    }

    /** One row more than {@code max}, if there is, which tells that there are more. */
    private List<JdbcRow<E>> rows(String range, long after, long upto, int max) throws SQLException {
        if (max < 1) {
            throw new IllegalArgumentException("max must be >= 1, not " + max);
        }
        String sql = "SELECT " + columns + ", " + column + " AS " + CURSOR + " FROM " + table + " WHERE (" + filter + ") AND "
            + range.replace("{c}", column) + " LIMIT ?";
        return query(sql, 0, rs -> new JdbcRow<>(rs.getLong(CURSOR), mapper.map(rs)), after, upto, max + 1L);
    }

    private <T> List<T> query(String sql, int timeoutSeconds, RowMapper<T> rowMapper, long... parameters) throws SQLException {
        try (Connection conn = dataSource.getConnection();
             PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setQueryTimeout(timeoutSeconds);
            for (int i = 0; i < parameters.length; i++) {
                ps.setLong(i + 1, parameters[i]);
            }
            List<T> rows = new ArrayList<>();
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    rows.add(rowMapper.map(rs));
                }
            }
            return rows;
        }
    }

    @Override
    public Long after(String partition, JdbcRow<E> entry) {
        return entry.cursor();
    }

    @Override
    public List<Range<Long>> split(String partition, Long from, Long to, int chunks) throws Exception {
        if (to <= from || chunks <= 1) {
            return List.of(new Range<>(from, to));
        }
        long effectiveFrom = from;
        if (from == Long.MIN_VALUE) {
            try (Connection conn = dataSource.getConnection();
                 PreparedStatement ps = conn.prepareStatement(
                     "SELECT min(" + column + ") FROM " + table + (!filter.isEmpty() ? " WHERE " + filter : ""));
                 ResultSet rs = ps.executeQuery()) {
                if (rs.next()) {
                    long min = rs.getLong(1);
                    if (!rs.wasNull() && min > Long.MIN_VALUE && min <= to) {
                        effectiveFrom = min - 1L;
                    }
                }
            }
        }
        List<Range<Long>> split = Splittable.splitLong(effectiveFrom, to, chunks);
        if (effectiveFrom == from || split.isEmpty()) {
            return split;
        }
        List<Range<Long>> adjusted = new ArrayList<>(split.size());
        adjusted.add(new Range<>(from, split.getFirst().to()));
        for (int i = 1; i < split.size(); i++) {
            adjusted.add(split.get(i));
        }
        return List.copyOf(adjusted);
    }

    /**
     * The highest value in the table that no row can appear below any more, or {@link #beginning} while it has no rows. Fails if
     * that isn't known yet, because of a transaction that writes to the table and stays open.
     */
    @Override
    public Long latest(String partition) throws SQLException, InterruptedException {
        if (commitOrdered) {
            return highest(filter);
        }
        long upto = settle();
        if (upto == Long.MIN_VALUE && isUnsettled()) {
            throw new IllegalStateException("The latest row of " + table + " isn't known until those have ended their transactions that are"
                + " writing to the table");
        }
        return highest("(" + filter + ") AND " + column + " <= " + upto);
    }

    private synchronized boolean isUnsettled() {
        return unsettled != null;
    }

    /** Counts the rows after the cursor, which fails if it takes longer than {@linkplain #lagTimeout allowed}. */
    @Override
    public long behind(String partition, Long cursor) throws SQLException {
        return query("SELECT COUNT(*) FROM " + table + " WHERE (" + filter + ") AND " + column + " > ?",
            Math.clamp(lagTimeout.plusMillis(999).toSeconds(), 1, Integer.MAX_VALUE), rs -> rs.getLong(1), cursor).getFirst();
    }
}
