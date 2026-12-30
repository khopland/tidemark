package io.github.khopland.tidemark.publish;

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.List;
import javax.sql.DataSource;

import io.github.khopland.tidemark.FeedException;
import io.github.khopland.tidemark.FeedExtension;
import io.github.khopland.tidemark.FeedSchema;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * The tables for feed publishing ({@code feed_publish_schema_version}, {@code feed_log}, {@code feed_event_seq},
 * and {@code feed_event}). Applications that only read feeds do not depend on {@code tidemark-publish} and never
 * create these tables.
 */
public final class PublishSchema {

    /** The schema that the tables are in unless another is chosen. */
    public static final String DEFAULT_NAME = FeedSchema.DEFAULT_NAME;

    /** A script, which can be run again. It notes in {@code feed_publish_schema_version} that it has run. */
    public record Script(int version, String name, String sql) {}

    private static final List<String> NAMES = List.of("V001__publish");
    private static final int OLDEST_POSTGRES = 15;
    private static final long LOCK = 0x7469_6465_7075_6201L; // "tidepub\1"
    private static final Logger log = LoggerFactory.getLogger(PublishSchema.class);

    private PublishSchema() {}

    /** The scripts for publishing tables in {@code schema}, in the order to run them. They don't create the schema itself. */
    public static List<Script> scripts(String schema) {
        FeedExtension.checkSchema(schema);
        return NAMES.stream().map(name -> new Script(Integer.parseInt(name.substring(1, 4)), name,
            PublishSql.inSchema(PublishSql.read("schema/" + name), schema))).toList();
    }

    /** Creates the schema and its publishing tables, or updates them. Several nodes may do it at once. */
    public static void migrate(DataSource dataSource, String schema) {
        List<Script> scripts = scripts(schema);
        try (Connection conn = dataSource.getConnection()) {
            if (version(conn, schema) >= scripts.getLast().version()) {
                return;
            }
            boolean autoCommit = conn.getAutoCommit();
            conn.setAutoCommit(false);
            try (Statement statement = conn.createStatement()) {
                statement.execute("SELECT pg_advisory_xact_lock(" + LOCK + ")");
                if (!query(conn, "SELECT to_regnamespace('\"" + schema + "\"') IS NOT NULL", rs -> rs.getBoolean(1))) {
                    statement.execute("CREATE SCHEMA \"" + schema + "\"");
                }
                int from = version(conn, schema);
                for (Script script : scripts) {
                    if (script.version() > from) {
                        statement.execute(script.sql());
                        log.info("Ran {} in schema {}", script.name(), schema);
                    }
                }
                conn.commit();
            } catch (Throwable t) {
                try {
                    conn.rollback();
                } catch (SQLException suppressed) {
                    t.addSuppressed(suppressed);
                }
                throw t;
            } finally {
                PublishDb.restoreAutoCommit(conn, autoCommit);
            }
        } catch (SQLException e) {
            throw new FeedException("Failed to create or update the publishing tables in schema " + schema, e);
        }
    }

    /** Fails if a publishing schema script has not run. */
    public static void check(DataSource dataSource, String schema) {
        int needed = scripts(schema).getLast().version();
        try (Connection conn = dataSource.getConnection()) {
            int found = version(conn, schema);
            if (found < needed) {
                throw new IllegalStateException("Schema " + schema + " has version " + found + " of the publishing tables, and " + needed
                    + " is needed. Call PublishSchema.migrate, run PublishSchema.scripts, or don't set migrateSchema(false)");
            }
        } catch (SQLException e) {
            throw new FeedException("Failed to read which publishing tables schema " + schema + " has", e);
        }
    }

    private static int version(Connection conn, String schema) throws SQLException {
        int postgres = conn.getMetaData().getDatabaseMajorVersion();
        if (postgres < OLDEST_POSTGRES) {
            throw new IllegalStateException("Postgres " + OLDEST_POSTGRES + " or newer is needed, not " + postgres);
        }
        String table = '"' + schema + "\".feed_publish_schema_version";
        return query(conn, "SELECT to_regclass('" + table + "') IS NOT NULL", rs -> rs.getBoolean(1))
            ? query(conn, "SELECT COALESCE(max(version), 0) FROM " + table, rs -> rs.getInt(1)) : 0;
    }

    private static <T> T query(Connection conn, String sql, PublishDb.Row<T> row) throws SQLException {
        try (Statement statement = conn.createStatement(); ResultSet rs = statement.executeQuery(sql)) {
            rs.next();
            return row.map(rs);
        }
    }
}
