package io.github.khopland.tidemark;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.IntStream;
import javax.sql.DataSource;

import io.github.khopland.tidemark.test.FeedTester;

import org.assertj.core.api.SoftAssertions;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import static org.assertj.core.api.Assertions.assertThat;

/** What the feeds' statements read with many feeds, keys and events: never all of them, also when the planner believes there are none. */
final class FeedStatementPlanTest {

    /** What the planner believes about the tables. */
    enum Statistics {
        FRESH,
        /** From before there were feeds. */
        OLD,
        /**
         * From a vacuum that found only removed events and keys, but had to leave them because of a transaction that is still
         * open. The feeds themselves are not removed.
         */
        ALL_DEAD
    }

    private static final int PAGE = 100;
    /** The keys of a partition, and the events of a log. */
    private static final int ALL = 100_000;
    /** More than any statement needs. The pages alone don't tell when one reads {@link #ALL}, since the rows here are small. */
    private static final int MOST_ROWS = 3 * FeedStore.BATCH;
    private static final String FEED = "f1";
    private static final Duration LEASE = Duration.ofMinutes(5);

    @FunctionalInterface
    private interface Work {
        void run(Connection conn) throws SQLException;
    }

    /** @param pages the most pages, of tables and indexes, that the statement may read */
    private record Hot(int pages, Work work) {}

    /** @param rows the rows and index entries read */
    private record Cost(long scans, long rows, long pages) {}

    @RegisterExtension
    final FeedTester tester = FeedTester.of();

    @ParameterizedTest
    @EnumSource
    void statementsReadFewPages(Statistics statistics) throws Exception {
        String schema = "tidemark";
        try (Connection conn = tester.dataSource().getConnection(); Statement st = conn.createStatement()) {
            FeedStore store = new FeedStore(new Db(only(conn), schema, () -> Duration.ZERO));
            for (String table : List.of("feed", "feed_seen_key", "feed_issue")) {
                st.execute("ALTER TABLE " + schema + "." + table + " SET (autovacuum_enabled = false)");
            }
            st.execute("ANALYZE");
            st.execute("INSERT INTO " + schema + ".feed (feed_name, partition_name, cursor_value) SELECT 'f' || f, CASE WHEN p > 0 THEN 'p' || p"
                + " ELSE '' END, CASE WHEN p > 0 THEN '0' END FROM generate_series(1, 200) f, generate_series(0, 50) p");
            FeedStore.Claimed claimed = store.claim(Map.of(FEED, 1), LEASE).taken().getFirst();
            FeedRow row = claimed.row();
            st.execute("INSERT INTO " + schema + ".feed_seen_key (scope, seen_at, dedup_key) SELECT s, now() - interval '1 day' * (i % 100), 'k' || i"
                + " FROM unnest(ARRAY[" + row.id() + ", " + (row.id() + 1) + "]) s, generate_series(1, " + ALL + ") i");
            st.execute("INSERT INTO " + schema + ".feed_issue (kind, feed_name, partition_name, before_cursor, cursor_value, error, created_at)"
                + " SELECT 'dead_letter', '" + FEED + "', 'p1', i, i + 1, 'boom', now() FROM generate_series(1, " + ALL + ") i");
            if (statistics == Statistics.FRESH) {
                st.execute("ANALYZE");
            } else if (statistics == Statistics.ALL_DEAD) {
                st.execute("UPDATE pg_class SET reltuples = 0, relpages = pg_relation_size(oid) / 8192 WHERE relname LIKE 'feed\\_%' AND relname NOT IN ('feed_pkey', 'feed_name_uq')");
            }
            SoftAssertions soft = new SoftAssertions();
            statements(store, claimed).forEach((name, hot) -> {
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

    private static Map<String, Hot> statements(FeedStore store, FeedStore.Claimed claimed) {
        FeedRow row = claimed.row();
        FeedStep<String> step = new FeedStep<>(List.of("e"), "1", null, null, false, false, true, false, false, true);
        List<String> keys = IntStream.range(0, PAGE).mapToObj(i -> "k" + i * 7).toList();
        List<FeedStore.Ended> turns = store.claim(Map.of("f2", 4), LEASE).taken().stream()
            .map(one -> new FeedStore.Ended(one.row(), one.lease(), new TurnEnd.Release(Duration.ofSeconds(1), true))).toList();
        Map<String, Hot> hot = new LinkedHashMap<>();
        // The first statement: Postgres 19 reads up to 6 pages more to plan it than to run it again
        hot.put("read a partition", new Hot(20, _ -> store.row(FEED, "p1")));
        hot.put("take partitions", new Hot(400, _ -> assertThat(store.claim(Map.of(FEED, 4), LEASE).taken()).hasSize(4)));
        hot.put("find nothing to take", new Hot(300, _ -> assertThat(store.claim(Map.of(FEED, 0), LEASE).taken()).isEmpty()));
        hot.put("renew a lease", new Hot(20, _ -> assertThat(store.renew(Map.of(claimed.lease(), row.id()), LEASE)).hasSize(1)));
        hot.put("claim keys", new Hot(1_400, conn -> store.claimKeys(conn, row, keys, Duration.ofDays(1))));
        hot.put("check the fence", new Hot(20, conn -> assertThat(store.fence(conn, row, claimed.lease())).isTrue()));
        hot.put("move on", new Hot(60, _ -> assertThat(store.advance(null, row, claimed.lease(), step, 1, 0, true, false, null)).isNotNull()));
        hot.put("forget the keys of a run", new Hot(10, _ -> store.endRun(row, claimed.lease())));
        hot.put("go through old keys", new Hot(8_000, _ -> assertThat(store.pruneKeys(row, "", Duration.ofDays(50))).isNotNull()));
        hot.put("keep a dead letter", new Hot(30, conn -> store.putDeadLetter(conn, row, "5", "6", "boom")));
        hot.put("list dead letters", new Hot(30, _ -> assertThat(store.deadLetters(FEED, null, null, PAGE)).hasSize(PAGE)));
        hot.put("read a dead letter", new Hot(20, _ -> assertThat(store.deadLetters(FEED, null, 50L, 1)).hasSize(1)));
        hot.put("take a dead letter", new Hot(20, conn -> assertThat(store.takeDeadLetter(conn, FEED, 50)).isTrue()));
        hot.put("delete old dead letters", new Hot(20, _ -> store.pruneDeadLetters()));
        hot.put("take rate limit", new Hot(20, _ -> store.takeRateLimit(FEED, new FeedSpec.RateLimit(100, Duration.ofSeconds(1)))));
        hot.put("check parked keys", new Hot(20, _ -> store.activeParkedKeys(FEED, "p1", keys)));
        hot.put("read due parked keys", new Hot(20, _ -> store.dueParkedKeys(FEED, "p1", PAGE)));
        hot.put("note why a parked key failed", new Hot(20, _ -> store.parkedKeyFailed(row, claimed.lease(), "k1", "boom", Duration.ofSeconds(1))));
        hot.put("list shadow diffs", new Hot(20, _ -> store.shadowDiffs(FEED, PAGE)));
        hot.put("promote a shadow", new Hot(20, _ -> store.promoteShadow(FEED, null, "tester")));
        hot.put("wake a feed", new Hot(300, _ -> store.wake(List.of(FEED), null)));
        hot.put("give a partition back", new Hot(20, _ -> store.end(row, claimed.lease(), new TurnEnd.Release(Duration.ofSeconds(1), true))));
        hot.put("give partitions back together", new Hot(80, _ -> assertThat(store.endAll(turns)).hasSize(4)));
        FeedStore.Claimed releaseClaim = store.claim(Map.of("f3", 1), LEASE).taken().getFirst();
        hot.put("move on and give back", new Hot(60, _ -> {
            FeedStore.Moved moved = store.advance(null, releaseClaim.row(), releaseClaim.lease(), step, 1, 0, true, false, Duration.ofSeconds(1));
            assertThat(moved).isNotNull();
            assertThat(moved.due()).isNotNull();
        }));
        return hot;
    }

    /** Hands out {@code conn} only, and leaves it open. */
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
                + " WHERE t.schemaname = '" + schema + "' AND t.relname IN ('feed', 'feed_seen_key', 'feed_issue')")) {
            assertThat(rs.next()).isTrue();
            return new Cost(rs.getLong(1), rs.getLong(2), rs.getLong(3));
        }
    }
}
