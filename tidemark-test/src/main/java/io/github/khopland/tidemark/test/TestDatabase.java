package io.github.khopland.tidemark.test;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;

import io.github.khopland.tidemark.FeedSchema;

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import io.zonky.test.db.postgres.embedded.EmbeddedPostgres;

/** A database of its own for a test, with the tables of the feeds, on an embedded Postgres that the tests of a JVM share. */
public final class TestDatabase implements AutoCloseable {

    private static final AtomicInteger COUNT = new AtomicInteger();
    private static final String TEMPLATE = "tidemark_template";

    /** Started by the first test that needs it. */
    private static final class Server {
        static final EmbeddedPostgres POSTGRES = start();

        private static EmbeddedPostgres start() {
            try {
                EmbeddedPostgres postgres = EmbeddedPostgres.builder().setServerConfig("max_connections", "300")
                    .setServerConfig("fsync", "off").setServerConfig("full_page_writes", "off").start();
                Runtime.getRuntime().addShutdownHook(new Thread(() -> {
                    try {
                        postgres.close(); // a killed one keeps its shared memory
                    } catch (IOException ignored) {
                        // the JVM stops
                    }
                }, "tidemark-test-postgres"));
                execute(postgres, "CREATE DATABASE " + TEMPLATE);
                try (HikariDataSource pool = pool(postgres, TEMPLATE, 1)) {
                    FeedSchema.migrate(pool, FeedSchema.DEFAULT_NAME);
                }
                return postgres;
            } catch (IOException e) {
                throw new UncheckedIOException("Failed to start an embedded Postgres", e);
            }
        }
    }

    private final String name;
    private final HikariDataSource dataSource;
    private final List<HikariDataSource> pools = new CopyOnWriteArrayList<>();

    private TestDatabase(String name) {
        this.name = name;
        this.dataSource = newPool(20);
    }

    public static TestDatabase create() {
        return create("TEMPLATE " + TEMPLATE + " STRATEGY FILE_COPY");
    }

    /** A database without any tables. */
    public static TestDatabase empty() {
        return create("");
    }

    private static TestDatabase create(String how) {
        String name = "tidemark_" + COUNT.incrementAndGet();
        execute(Server.POSTGRES, "CREATE DATABASE " + name + " " + how);
        return new TestDatabase(name);
    }

    public HikariDataSource dataSource() {
        return dataSource;
    }

    /** Another pool on this database, such as for another node. It is closed with the database. */
    public HikariDataSource newPool(int size) {
        HikariDataSource pool = pool(Server.POSTGRES, name, size);
        pools.add(pool);
        return pool;
    }

    private static HikariDataSource pool(EmbeddedPostgres postgres, String database, int size) {
        HikariConfig config = new HikariConfig();
        config.setJdbcUrl(url(postgres, database));
        config.setUsername("postgres");
        config.setMaximumPoolSize(size);
        config.setMinimumIdle(1);
        config.setConnectionTimeout(5_000);
        config.setPoolName(database);
        return new HikariDataSource(config);
    }

    private static String url(EmbeddedPostgres postgres, String database) {
        return "jdbc:postgresql://localhost:" + postgres.getPort() + "/" + database;
    }

    private static void execute(EmbeddedPostgres postgres, String sql) {
        try (Connection conn = DriverManager.getConnection(url(postgres, "postgres"), "postgres", "");
             Statement statement = conn.createStatement()) {
            statement.execute(sql);
        } catch (SQLException e) {
            throw new IllegalStateException("Failed to run " + sql, e);
        }
    }

    @Override
    public void close() {
        pools.forEach(HikariDataSource::close);
        execute(Server.POSTGRES, "DROP DATABASE IF EXISTS " + name + " WITH (FORCE)");
    }
}
