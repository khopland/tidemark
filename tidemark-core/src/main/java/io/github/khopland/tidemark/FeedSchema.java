package io.github.khopland.tidemark;

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.List;
import java.util.Objects;
import java.util.regex.Pattern;
import javax.sql.DataSource;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * The tables of the feeds. {@link Feeds#start()} creates and updates them, unless
 * {@link Feeds.Builder#migrateSchema(boolean) migrateSchema(false)} leaves that to {@link #migrate}, or to a tool that runs the
 * {@link #scripts}.
 */
public final class FeedSchema {

    /** The schema that the tables are in unless another is chosen. */
    public static final String DEFAULT_NAME = "tidemark";

    /** A script, which can be run again. It notes in {@code feed_schema_version} that it has run. */
    public record Script(int version, String name, String sql) {}

    private static final List<String> NAMES = List.of("V001__feeds", "V002__dead_letters", "V003__rate_limits_and_shadow");
    private static final Pattern NAME = Pattern.compile("[a-z_][a-z0-9_]{0,62}");
    private static final int OLDEST_POSTGRES = 15;
    private static final long LOCK = 0x6665_6564_6d61_726bL; // "tidemark"
    private static final Logger log = LoggerFactory.getLogger(FeedSchema.class);

    private FeedSchema() {}

    /** The scripts for tables in {@code schema}, in the order to run them. They don't create the schema itself. */
    public static List<Script> scripts(String schema) {
        checkName(schema);
        return NAMES.stream().map(name -> new Script(Integer.parseInt(name.substring(1, 4)), name,
            Sql.inSchema(Sql.read("schema/" + name), schema))).toList();
    }

    /**
     * Creates the schema and its tables, or updates them. Several nodes may do it at once. The tables that Varde 0.3.0 made
     * for its feeds are taken over with all that is in them.
     */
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
                Db.restoreAutoCommit(conn, autoCommit);
            }
        } catch (SQLException e) {
            throw new FeedException("Failed to create or update the tables of the feeds in schema " + schema, e);
        }
    }

    /** Fails if a script has not run. */
    static void check(DataSource dataSource, String schema) {
        int needed = scripts(schema).getLast().version();
        try (Connection conn = dataSource.getConnection()) {
            int found = version(conn, schema);
            if (found < needed) {
                throw new IllegalStateException("Schema " + schema + " has version " + found + " of the feeds' tables, and " + needed
                    + " is needed. Call FeedSchema.migrate, run FeedSchema.scripts, or don't set migrateSchema(false)");
            }
        } catch (SQLException e) {
            throw new FeedException("Failed to read which tables schema " + schema + " has", e);
        }
    }

    /** The last script that has run, or 0. */
    private static int version(Connection conn, String schema) throws SQLException {
        int postgres = conn.getMetaData().getDatabaseMajorVersion();
        if (postgres < OLDEST_POSTGRES) {
            throw new IllegalStateException("Postgres " + OLDEST_POSTGRES + " or newer is needed, not " + postgres);
        }
        String table = '"' + schema + "\".feed_schema_version";
        return query(conn, "SELECT to_regclass('" + table + "') IS NOT NULL", rs -> rs.getBoolean(1))
            ? query(conn, "SELECT COALESCE(max(version), 0) FROM " + table, rs -> rs.getInt(1)) : 0;
    }

    private static <T> T query(Connection conn, String sql, Db.Row<T> row) throws SQLException {
        try (Statement statement = conn.createStatement(); ResultSet rs = statement.executeQuery(sql)) {
            rs.next();
            return row.map(rs);
        }
    }

    static String checkName(String schema) {
        if (!NAME.matcher(Objects.requireNonNull(schema, "schema")).matches()) {
            throw new IllegalArgumentException("A schema name must match " + NAME + ", not '" + schema + "'");
        }
        return schema;
    }
}
