package io.github.khopland.tidemark;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;
import java.util.function.Function;

import org.jspecify.annotations.Nullable;

/**
 * Transactional context passed to feed handlers. SQL executed on {@link #connection()},
 * {@link #update(String, Object...)}, or {@link #beforeCommit(SqlWork)} commits atomically with
 * the feed's cursor advance (or before broker acknowledgement for {@link io.github.khopland.tidemark.source.AckSource} feeds).
 */
public final class FeedContext {

    /** Binds one item to a {@link PreparedStatement} in {@link #batchUpdate}. */
    @FunctionalInterface
    public interface StatementBinder<T> {
        void bind(PreparedStatement ps, T item) throws SQLException;
    }

    /** Work in the transaction of a page. */
    @FunctionalInterface
    public interface SqlWork {
        void run(Connection conn) throws Exception;
    }

    private final FeedRow row;
    private final FeedTx tx;
    private final Map<Class<?>, Function<FeedContext, ?>> makers;
    private final @Nullable FeedLogs logs;
    private final Map<Class<?>, Object> made = new HashMap<>();

    FeedContext(FeedRow row, FeedTx tx, Map<Class<?>, Function<FeedContext, ?>> makers, @Nullable FeedLogs logs) {
        this.row = row;
        this.tx = tx;
        this.makers = makers;
        this.logs = logs;
    }

    /** The name of the feed. */
    public String feed() {
        return row.feed();
    }

    /** The partition, or the lane of an acknowledged feed, that is being read. */
    public String partition() {
        return row.reads();
    }

    /** The id of the {@linkplain FeedClient#replay replay} that is being read, or null when it isn't one. */
    public @Nullable String replayId() {
        return row.replayId();
    }

    /**
     * The connection whose transaction moves the feed. It is taken from the pool on the first call, so a handler that
     * doesn't ask for it holds none while it runs. Do not commit, roll back or close it.
     */
    public Connection connection() {
        try {
            return tx.forHandler();
        } catch (SQLException e) {
            throw new FeedException("Failed to open a connection for a feed", e);
        }
    }

    /**
     * Convenience helper to execute a parameterized {@code INSERT}, {@code UPDATE}, or {@code DELETE}
     * inside the page's transaction.
     */
    public int update(String sql, @Nullable Object... args) throws SQLException {
        Objects.requireNonNull(sql, "sql");
        try (PreparedStatement ps = connection().prepareStatement(sql)) {
            for (int i = 0; i < args.length; i++) {
                ps.setObject(i + 1, args[i]);
            }
            return ps.executeUpdate();
        }
    }

    /**
     * Executes a batched parameterized {@code INSERT}, {@code UPDATE}, or {@code DELETE} for all
     * {@code items} in a single JDBC batch round-trip inside the page's transaction.
     */
    public <T> int[] batchUpdate(String sql, java.util.Collection<T> items, StatementBinder<T> binder) throws SQLException {
        Objects.requireNonNull(sql, "sql");
        Objects.requireNonNull(items, "items");
        Objects.requireNonNull(binder, "binder");
        if (items.isEmpty()) {
            return new int[0];
        }
        try (PreparedStatement ps = connection().prepareStatement(sql)) {
            for (T item : items) {
                binder.bind(ps, item);
                ps.addBatch();
            }
            return ps.executeBatch();
        }
    }

    /**
     * Convenience helper to execute a parameterized SQL statement inside the page's transaction.
     */
    public boolean execute(String sql, @Nullable Object... args) throws SQLException {
        Objects.requireNonNull(sql, "sql");
        try (PreparedStatement ps = connection().prepareStatement(sql)) {
            for (int i = 0; i < args.length; i++) {
                ps.setObject(i + 1, args[i]);
            }
            return ps.execute();
        }
    }

    /**
     * Appends {@code event} to a local {@link PublishedFeed} atomically inside this page's Postgres
     * transaction, waking downstream readers after commit.
     */
    public <T> void publish(Class<? extends PublishedFeed<T>> target, @Nullable String key, T event) {
        Objects.requireNonNull(target, "target");
        Objects.requireNonNull(event, "event");
        if (logs == null) {
            throw new IllegalStateException("Published feeds are not available in this context");
        }
        logs.append(connection(), null, target, Map.of(), java.util.Collections.singletonList(key), java.util.List.of(event));
    }

    /**
     * Runs {@code work} in the transaction that moves the feed, once the handler has returned. It is dropped if the handler
     * fails or its entries are handled again. A page that only writes in this way holds no connection while its handler runs.
     *
     * <p>Unlike what is written on {@link #connection()}, it may be lost in a crash of the database, though only together with
     * the position, and the page is then read again.
     */
    public void beforeCommit(SqlWork work) {
        tx.beforeCommit(Objects.requireNonNull(work, "work"));
    }

    /**
     * Runs {@code action} once the page has committed. That is best effort: it doesn't run if the node stops first, and what it
     * throws is logged.
     */
    public void afterCommit(Runnable action) {
        tx.afterCommit(Objects.requireNonNull(action, "action"));
    }

    /**
     * What {@link Feeds.Builder#context} makes for this type. It is made once for each context, and so for the entries that
     * commit or are undone together.
     */
    public <T> T get(Class<T> type) {
        Object found = made.get(type);
        if (found == null) {
            Function<FeedContext, ?> maker = makers.get(type);
            if (maker == null) {
                throw new IllegalStateException("Nothing makes a " + type.getName() + "; add it with Feeds.Builder.context(...)");
            }
            found = Objects.requireNonNull(maker.apply(this), type.getName());
            made.put(type, found);
        }
        return type.cast(found);
    }
}
