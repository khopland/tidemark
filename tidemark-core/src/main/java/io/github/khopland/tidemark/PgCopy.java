package io.github.khopland.tidemark;

import java.io.IOException;
import java.io.Reader;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.Collection;
import java.util.List;

/**
 * Reflection bridge to PostgreSQL JDBC's {@code CopyManager} / {@code CopyIn} API so
 * {@code tidemark-core} avoids compile-time coupling to pgjdbc's internal annotations.
 */
final class PgCopy {

    private static final int FLUSH_CHARS = 32_768;

    private record Api(
        Class<?> pgConnection,
        Method getCopyAPI,
        Method copyInStream,
        Method copyInReader,
        Method writeToCopy,
        Method endCopy,
        Method isActive,
        Method cancelCopy
    ) {}

    private static final Api API = loadApi();

    private PgCopy() {}

    private static Api loadApi() {
        try {
            Class<?> pgConn = Class.forName("org.postgresql.PGConnection");
            Class<?> copyManager = Class.forName("org.postgresql.copy.CopyManager");
            Class<?> copyIn = Class.forName("org.postgresql.copy.CopyIn");
            return new Api(
                pgConn,
                pgConn.getMethod("getCopyAPI"),
                copyManager.getMethod("copyIn", String.class),
                copyManager.getMethod("copyIn", String.class, Reader.class),
                copyIn.getMethod("writeToCopy", byte[].class, int.class, int.class),
                copyIn.getMethod("endCopy"),
                copyIn.getMethod("isActive"),
                copyIn.getMethod("cancelCopy")
            );
        } catch (ReflectiveOperationException e) {
            throw new IllegalStateException("PostgreSQL JDBC CopyManager API is not available on the classpath", e);
        }
    }

    static <T> long copyIn(
        Connection conn, String table, List<String> columns, Collection<T> items, FeedContext.CopyRowWriter<T> writer
    ) throws Exception {
        Object copyManager = copyManager(conn);
        String sql = buildCopySql(table, columns);
        Object copy = invoke(API.copyInStream, copyManager, sql);
        StringBuilder buf = new StringBuilder(Math.min(FLUSH_CHARS, items.size() * 64 + 64));
        CopyRow row = new CopyRow(buf);
        try {
            for (T item : items) {
                row.reset();
                writer.write(row, item);
                if (row.writtenColumns() != columns.size()) {
                    throw new IllegalStateException("Expected " + columns.size() + " COPY columns for " + table
                        + ", but writer emitted " + row.writtenColumns());
                }
                buf.append('\n');
                if (buf.length() >= FLUSH_CHARS) {
                    flush(copy, buf);
                }
            }
            if (!buf.isEmpty()) {
                flush(copy, buf);
            }
            return (Long) invoke(API.endCopy, copy);
        } catch (Throwable t) {
            try {
                if (Boolean.TRUE.equals(invoke(API.isActive, copy))) {
                    invoke(API.cancelCopy, copy);
                }
            } catch (Throwable suppressed) {
                t.addSuppressed(suppressed);
            }
            throw t;
        }
    }

    static long copyInRaw(Connection conn, String copySql, Reader reader) throws SQLException, IOException {
        try {
            Object copyManager = copyManager(conn);
            return (Long) invoke(API.copyInReader, copyManager, copySql, reader);
        } catch (SQLException | IOException e) {
            throw e;
        } catch (Exception e) {
            throw new SQLException("PostgreSQL COPY failed", e);
        }
    }

    private static Object copyManager(Connection conn) throws SQLException {
        try {
            Object pg = conn.unwrap(API.pgConnection);
            return invoke(API.getCopyAPI, pg);
        } catch (SQLException e) {
            throw e;
        } catch (Exception e) {
            throw new SQLException("Failed to unwrap PostgreSQL PGConnection for COPY", e);
        }
    }

    private static void flush(Object copy, StringBuilder buf) throws Exception {
        byte[] bytes = buf.toString().getBytes(StandardCharsets.UTF_8);
        invoke(API.writeToCopy, copy, bytes, 0, bytes.length);
        buf.setLength(0);
    }

    private static Object invoke(Method method, Object target, Object... args) throws Exception {
        try {
            return method.invoke(target, args);
        } catch (InvocationTargetException e) {
            Throwable cause = e.getCause();
            if (cause instanceof Exception ex) {
                throw ex;
            }
            if (cause instanceof Error err) {
                throw err;
            }
            throw new SQLException("PostgreSQL COPY invocation failed", cause);
        }
    }

    private static String buildCopySql(String table, List<String> columns) {
        StringBuilder sql = new StringBuilder(64 + columns.size() * 16);
        sql.append("COPY ").append(quoteTable(table)).append(" (");
        for (int i = 0; i < columns.size(); i++) {
            if (i > 0) {
                sql.append(", ");
            }
            sql.append(quoteIdent(columns.get(i), "column"));
        }
        sql.append(") FROM STDIN (FORMAT text)");
        return sql.toString();
    }

    private static String quoteTable(String table) {
        String trimmed = table.trim();
        int dot = trimmed.indexOf('.');
        if (dot < 0) {
            return quoteIdent(trimmed, "table");
        }
        if (trimmed.indexOf('.', dot + 1) >= 0) {
            throw new IllegalArgumentException("Invalid table name (expected table or schema.table): " + table);
        }
        return quoteIdent(trimmed.substring(0, dot), "schema") + "." + quoteIdent(trimmed.substring(dot + 1), "table");
    }

    private static String quoteIdent(String ident, String kind) {
        if (ident == null || ident.isBlank()) {
            throw new IllegalArgumentException("Blank " + kind + " identifier");
        }
        return "\"" + ident.replace("\"", "\"\"") + "\"";
    }
}
