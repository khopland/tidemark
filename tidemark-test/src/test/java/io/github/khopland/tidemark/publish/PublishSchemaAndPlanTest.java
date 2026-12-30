package io.github.khopland.tidemark.publish;

import java.io.InputStream;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.stream.IntStream;
import javax.sql.DataSource;

import io.github.khopland.tidemark.test.TestDatabase;

import org.assertj.core.api.SoftAssertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Schema lifecycle and query-plan bounds for {@code tidemark-publish} ({@code feed_log} and {@code feed_event}). */
final class PublishSchemaAndPlanTest {

    enum Statistics {
        FRESH,
        OLD,
        ALL_DEAD
    }

    private static final int PAGE = 100;
    private static final int ALL = 100_000;
    private static final int MOST_ROWS = 3 * PublishStore.BATCH;

    @FunctionalInterface
    private interface Work {
        void run(Connection conn) throws SQLException;
    }

    private record Hot(int pages, Work work) {}

    private record Cost(long scans, long rows, long pages) {}

    @Test
    void severalNodesMayCreatePublishTablesAtOnce() throws Exception {
        try (TestDatabase database = TestDatabase.empty(); ExecutorService nodes = Executors.newVirtualThreadPerTaskExecutor()) {
            List<Future<?>> starting = new ArrayList<>();
            for (int i = 0; i < 8; i++) {
                starting.add(nodes.submit(() -> PublishSchema.migrate(database.dataSource(), "orders")));
            }
            for (Future<?> node : starting) {
                node.get();
            }
            PublishSchema.check(database.dataSource(), "orders");
        }
    }

    @Test
    void aStartWithoutPublishTablesSaysWhatToDo() {
        try (TestDatabase database = TestDatabase.empty();
             PublishedFeeds published = PublishedFeeds.builder(database.dataSource()).migrateSchema(false).build()) {
            assertThatThrownBy(published::start).isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("version 0").hasMessageContaining("PublishSchema.migrate");
        }
    }

    @Test
    void publishScriptsUseRequestedSchema() {
        assertThat(PublishSchema.scripts("orders")).allSatisfy(script -> assertThat(script.sql())
            .contains("\"orders\".feed_")
            .doesNotContain("tidemark."));
        assertThatThrownBy(() -> PublishSchema.scripts("no; DROP")).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void aReleasedPublishScriptNeverChanges() throws Exception {
        List<String> now = new ArrayList<>();
        for (PublishSchema.Script script : PublishSchema.scripts(PublishSchema.DEFAULT_NAME)) {
            byte[] hash = MessageDigest.getInstance("SHA-256").digest(resource("schema/" + script.name() + ".sql"));
            now.add(HexFormat.of().formatHex(hash) + "  " + script.name() + ".sql");
        }
        List<String> released = new String(resource("released-scripts.txt"), StandardCharsets.UTF_8).lines()
            .filter(line -> !line.startsWith("#")).toList();
        assertThat(now).containsAll(released);
    }

    @ParameterizedTest
    @EnumSource
    void publishStatementsReadFewPages(Statistics statistics) throws Exception {
        String schema = "tidemark";
        try (TestDatabase database = TestDatabase.empty()) {
            PublishSchema.migrate(database.dataSource(), schema);
            try (Connection conn = database.dataSource().getConnection(); Statement st = conn.createStatement()) {
                PublishStore store = new PublishStore(new PublishDb(only(conn), schema, () -> Duration.ZERO));
                for (String table : List.of("feed_log", "feed_event")) {
                    st.execute("ALTER TABLE " + schema + "." + table + " SET (autovacuum_enabled = false)");
                }
                st.execute("ANALYZE");
                st.execute("INSERT INTO " + schema + ".feed_log (feed_name) SELECT 'f' || f FROM generate_series(1, 10000) f");
                long log = Objects.requireNonNull(store.ensureLogs(List.of("f1")).get("f1"));
                st.execute("INSERT INTO " + schema + ".feed_event (log, position, event_id, appended_at, published_at, content_type, payload)"
                    + " SELECT " + log + ", i, gen_random_uuid(), now(), now() - interval '1 second' * (" + ALL + " - i), 'text', convert_to(repeat('x', 300), 'UTF8') FROM generate_series(1, " + ALL + ") i");
                st.execute("UPDATE " + schema + ".feed_log SET last_position = " + ALL + ", last_published_at = now() WHERE id = " + log);
                store.append(null, log, "text", Map.of("type", "paid"), IntStream.range(0, PAGE).mapToObj(i -> "k" + i).toList(),
                    IntStream.range(0, PAGE).mapToObj(_ -> new byte[1]).toList());
                if (statistics == Statistics.FRESH) {
                    st.execute("ANALYZE");
                } else if (statistics == Statistics.ALL_DEAD) {
                    st.execute("UPDATE pg_class SET reltuples = 0, relpages = pg_relation_size(oid) / 8192"
                        + " WHERE relname LIKE 'feed\\_%' AND relname NOT IN ('feed_log_pkey', 'feed_log_feed_name_key')");
                }
                SoftAssertions soft = new SoftAssertions();
                statements(store, log).forEach((name, hot) -> {
                    try {
                        Cost before = counts(st, schema);
                        hot.work.run(conn);
                        Cost after = counts(st, schema);
                        soft.assertThat(after.scans - before.scans).as("%s scans a table", name).isZero();
                        soft.assertThat(after.rows - before.rows).as("rows that %s reads", name).isLessThanOrEqualTo(MOST_ROWS);
                        soft.assertThat(after.pages - before.pages).as("pages that %s reads", name).isLessThanOrEqualTo(hot.pages);
                    } catch (SQLException e) {
                        soft.fail(name, e);
                    }
                });
                soft.assertAll();
            }
        }
    }

    private static Map<String, Hot> statements(PublishStore store, long log) {
        List<String> keys = IntStream.range(0, PAGE).mapToObj(i -> "k" + i * 7).toList();
        Map<String, Hot> hot = new LinkedHashMap<>();
        hot.put("ensure log", new Hot(20, _ -> assertThat(store.ensureLogs(List.of("f1"))).containsKey("f1")));
        hot.put("append an event", new Hot(12, _ -> store.append(null, log, "text", Map.of("type", "paid"), List.of("k"), List.of(new byte[1]))));
        hot.put("append events", new Hot(650, _ -> store.append(null, log, "text", Map.of("type", "paid"), keys, keys.stream().map(_ -> new byte[1]).toList())));
        hot.put("read events", new Hot(30, _ -> assertThat(store.events(log, 50_000, Long.MAX_VALUE, PAGE, false, 0).rows()).hasSize(PAGE)));
        hot.put("read events backward", new Hot(30, _ -> assertThat(store.events(log, 0, 50_000, PAGE, true, 0).rows()).hasSize(PAGE)));
        hot.put("read many events", new Hot(170, _ -> assertThat(store.events(log, 100, Long.MAX_VALUE, 1_000, false, 0).rows()).hasSize(1_000)));
        hot.put("number events", new Hot(3_000, _ -> assertThat(store.events(log, ALL, Long.MAX_VALUE, PAGE, false, PAGE).rows()).hasSize(PAGE)));
        hot.put("find a time", new Hot(120, _ -> assertThat(store.positionAt(log, Instant.now().minusSeconds(50_000))).isPositive()));
        hot.put("events behind", new Hot(300, _ -> assertThat(store.eventsBehind(log, 50_000)).isPositive()));
        hot.put("delete old events", new Hot(15_000, _ -> assertThat(store.trimEvents(log, Long.MAX_VALUE, Duration.ofSeconds(90_000))).isPositive()));
        return hot;
    }

    private static DataSource only(Connection conn) {
        Connection open = proxy(Connection.class, conn);
        return (DataSource) Proxy.newProxyInstance(DataSource.class.getClassLoader(), new Class<?>[] { DataSource.class }, (_, method, _) -> {
            if (method.getName().equals("getConnection")) {
                return open;
            }
            throw new UnsupportedOperationException(method.getName());
        });
    }

    private static <T> T proxy(Class<T> type, T target) {
        return type.cast(Proxy.newProxyInstance(type.getClassLoader(), new Class<?>[] { type }, (_, method, args) -> {
            try {
                return method.getName().equals("close") ? null : method.invoke(target, args);
            } catch (InvocationTargetException e) {
                throw e.getCause();
            }
        }));
    }

    private static Cost counts(Statement st, String schema) throws SQLException {
        st.execute("SELECT pg_stat_force_next_flush()");
        st.execute("SELECT pg_stat_clear_snapshot()");
        try (ResultSet rs = st.executeQuery("SELECT sum(t.seq_scan), sum(t.seq_tup_read) + (SELECT sum(i.idx_tup_read) FROM pg_stat_user_indexes i WHERE i.relid = ANY (array_agg(t.relid))),"
                + " sum(io.heap_blks_read + io.heap_blks_hit + io.idx_blks_read + io.idx_blks_hit)"
                + " FROM pg_stat_user_tables t JOIN pg_statio_user_tables io USING (relid)"
                + " WHERE t.schemaname = '" + schema + "' AND t.relname IN ('feed_log', 'feed_event')")) {
            assertThat(rs.next()).isTrue();
            return new Cost(rs.getLong(1), rs.getLong(2), rs.getLong(3));
        }
    }

    private static byte[] resource(String name) throws Exception {
        try (InputStream in = Objects.requireNonNull(PublishSchema.class.getResourceAsStream(name), name)) {
            return in.readAllBytes();
        }
    }
}
