package io.github.khopland.tidemark;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.sql.Types;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Function;
import java.util.function.IntFunction;
import java.util.function.Supplier;
import javax.sql.DataSource;

import org.jspecify.annotations.Nullable;
import org.postgresql.util.PGobject;

/**
 * Runs {@link Sql} statements in one schema, one at a time or several in one round trip. Several statements in auto-commit
 * mode are one transaction, and each sees what committed before it started.
 */
final class Db {

    /** Work on a connection that returns a result. */
    @FunctionalInterface
    interface Work<R extends @Nullable Object> {
        R run(Connection conn) throws SQLException;
    }

    @FunctionalInterface
    interface Row<T> {
        T map(ResultSet rs) throws SQLException;
    }

    private record Type(String name, IntFunction<Object[]> array) {}

    private static final Map<String, Type> TYPES = Map.of(
        "bigint", new Type("int8", Long[]::new), "int", new Type("int4", Integer[]::new),
        "boolean", new Type("bool", Boolean[]::new), "text", new Type("text", String[]::new),
        "bytea", new Type("bytea", byte[][]::new), "timestamptz", new Type("timestamptz", String[]::new),
        "uuid", new Type("uuid", UUID[]::new));
    private static final Sql ASYNC_COMMIT = Sql.load("async_commit");

    private final DataSource dataSource;
    private final String schema;
    private final Supplier<Duration> clockOffset;
    private final int timeoutSeconds;
    private final Map<Sql, String> texts = new ConcurrentHashMap<>();

    Db(DataSource dataSource, String schema, Supplier<Duration> clockOffset) {
        this(dataSource, FeedSchema.checkName(schema), clockOffset, 0);
    }

    private Db(DataSource dataSource, String schema, Supplier<Duration> clockOffset, int timeoutSeconds) {
        this.dataSource = dataSource;
        this.schema = schema;
        this.clockOffset = clockOffset;
        this.timeoutSeconds = timeoutSeconds;
    }

    /** The same, whose statements fail once they have run for {@code timeout}, rounded up to seconds. */
    Db withQueryTimeout(Duration timeout) {
        if (!Objects.requireNonNull(timeout, "timeout").isPositive()) {
            throw new IllegalArgumentException("A query timeout must be positive, not " + timeout);
        }
        return new Db(dataSource, schema, clockOffset, Math.clamp(timeout.plusMillis(999).toSeconds(), 1, Integer.MAX_VALUE));
    }

    /** Runs {@code work}, in which the statements of one {@link #run} are one transaction, on a connection of its own. */
    <R extends @Nullable Object> R auto(String failure, Work<R> work) {
        try (Connection conn = dataSource.getConnection()) {
            boolean autoCommit = conn.getAutoCommit();
            if (!autoCommit) {
                conn.setAutoCommit(true);
            }
            try {
                return work.run(conn);
            } finally {
                if (!autoCommit) {
                    restoreAutoCommit(conn, false);
                }
            }
        } catch (SQLException e) {
            throw new FeedException("Failed to " + failure, e);
        }
    }

    /** Runs {@code work} inside an explicit JDBC transaction that commits on return or rolls back on failure. */
    <R extends @Nullable Object> R inTx(String failure, Work<R> work) {
        try (Connection conn = dataSource.getConnection()) {
            boolean autoCommit = conn.getAutoCommit();
            conn.setAutoCommit(false);
            try {
                R result = work.run(conn);
                conn.commit();
                return result;
            } catch (Throwable t) {
                try {
                    conn.rollback();
                } catch (SQLException suppressed) {
                    t.addSuppressed(suppressed);
                }
                if (t instanceof SQLException e) {
                    throw new FeedException("Failed to " + failure, e);
                }
                if (t instanceof RuntimeException e) {
                    throw e;
                }
                if (t instanceof Error e) {
                    throw e;
                }
                throw new FeedException("Failed to " + failure, t);
            } finally {
                restoreAutoCommit(conn, autoCommit);
            }
        } catch (SQLException e) {
            throw new FeedException("Failed to " + failure, e);
        }
    }

    /** For {@code finally} blocks: a broken connection must not replace the failure that broke it. */
    static void restoreAutoCommit(Connection conn, boolean autoCommit) {
        try {
            conn.setAutoCommit(autoCommit);
        } catch (SQLException ignored) {
            // the pool discards a broken connection
        }
    }

    Call sql(Sql sql) {
        return new Call(sql);
    }

    /** The transaction may be lost in a crash of the database, but not without those after it. */
    Call asyncCommit() {
        return sql(ASYNC_COMMIT);
    }

    /** The database clock, moved by the test clock's offset. */
    Instant now(Connection conn) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement("SELECT now()"); ResultSet rs = ps.executeQuery()) {
            rs.next();
            return rs.getTimestamp(1).toInstant().plusNanos(offsetMicros() * 1_000L);
        }
    }

    private long offsetMicros() {
        return clockOffset.get().toNanos() / 1_000L;
    }

    private String text(Sql sql, long offsetMicros) {
        return offsetMicros == 0L ? texts.computeIfAbsent(sql, s -> s.text(schema, 0L)) : sql.text(schema, offsetMicros);
    }

    /** One statement with its parameters. */
    final class Call {
        private final Sql sql;
        private final Map<String, @Nullable Object> args = new HashMap<>();

        private Call(Sql sql) {
            this.sql = sql;
        }

        Call set(String name, @Nullable Object value) {
            args.put(name, value);
            return this;
        }

        /** Sets an array parameter to one value per item, or to NULL when every value is null. */
        <T extends @Nullable Object> Call column(String name, List<T> items, Function<? super T, ? extends @Nullable Object> value) {
            List<@Nullable Object> column = new ArrayList<>(items.size());
            boolean any = false;
            for (T item : items) {
                Object v = value.apply(item);
                any |= v != null;
                column.add(v);
            }
            return set(name, any ? column : null);
        }

        <T> List<T> list(Connection conn, Row<T> row) throws SQLException {
            try (Results results = run(conn, List.of(this))) {
                return results.list(row);
            }
        }

        <T> @Nullable T one(Connection conn, Row<T> row) throws SQLException {
            List<T> rows = list(conn, row);
            return rows.isEmpty() ? null : rows.getFirst();
        }

        int update(Connection conn) throws SQLException {
            try (Results results = run(conn, List.of(this))) {
                return results.count();
            }
        }
    }

    /** Sends the statements in one round trip. Read the results in the same order. */
    Results run(Connection conn, List<Call> calls) throws SQLException {
        long offset = offsetMicros();
        StringBuilder text = new StringBuilder();
        for (Call call : calls) {
            text.append(text.isEmpty() ? "" : ";\n").append(text(call.sql, offset));
        }
        PreparedStatement ps = conn.prepareStatement(text.toString());
        try {
            if (timeoutSeconds > 0) {
                ps.setQueryTimeout(timeoutSeconds);
            }
            int i = 1;
            for (Call call : calls) {
                for (Sql.Param param : call.sql.params) {
                    if (!call.args.containsKey(param.name())) {
                        throw new IllegalStateException("No value for SQL parameter :" + param.name());
                    }
                    bind(conn, ps, i++, param.type(), call.args.get(param.name()));
                }
            }
            ps.execute();
            return new Results(ps);
        } catch (Throwable t) {
            ps.close();
            throw t;
        }
    }

    static final class Results implements AutoCloseable {
        private final PreparedStatement ps;
        private boolean first = true;

        private Results(PreparedStatement ps) {
            this.ps = ps;
        }

        <T> List<T> list(Row<T> row) throws SQLException {
            next();
            List<T> out = new ArrayList<>();
            try (ResultSet rs = Objects.requireNonNull(ps.getResultSet(), "statement returned no rows")) {
                while (rs.next()) {
                    out.add(row.map(rs));
                }
            }
            return out;
        }

        int count() throws SQLException {
            next();
            return ps.getUpdateCount();
        }

        void skip() throws SQLException {
            next();
        }

        private void next() throws SQLException {
            if (!first) {
                ps.getMoreResults();
            }
            first = false;
        }

        @Override
        public void close() throws SQLException {
            ps.close();
        }
    }

    /**
     * Binds with an exact type, NULL too. With one parameter of unknown type, the driver splits statements that were
     * sent together into round trips and transactions of their own.
     */
    private static void bind(Connection conn, PreparedStatement ps, int i, String type, @Nullable Object value)
            throws SQLException {
        boolean isArray = type.endsWith("[]");
        Type t = Objects.requireNonNull(TYPES.get(isArray ? type.substring(0, type.length() - 2) : type), type);
        switch (value) {
            case null -> ps.setNull(i, Types.OTHER, isArray ? "_" + t.name : t.name);
            case Collection<?> items when isArray -> ps.setArray(i, conn.createArrayOf(t.name, items.toArray(t.array)));
            case Instant instant -> ps.setObject(i, instant.atOffset(ZoneOffset.UTC));
            case byte[] bytes -> ps.setBytes(i, bytes);
            case String text -> {
                PGobject typed = new PGobject(); // setString has no type when the URL says stringtype=unspecified
                typed.setType(t.name);
                typed.setValue(text);
                ps.setObject(i, typed);
            }
            default -> ps.setObject(i, value);
        }
    }

    static @Nullable Instant instant(ResultSet rs, String column) throws SQLException {
        Timestamp value = rs.getTimestamp(column);
        return value != null ? value.toInstant() : null;
    }

    /** A column that is never NULL. */
    static Instant time(ResultSet rs, String column) throws SQLException {
        return rs.getTimestamp(column).toInstant();
    }
}
