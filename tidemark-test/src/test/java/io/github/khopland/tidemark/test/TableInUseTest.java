package io.github.khopland.tidemark.test;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.ThreadLocalRandom;
import java.util.stream.LongStream;

import io.github.khopland.tidemark.FeedContext;
import io.github.khopland.tidemark.FeedHandler;
import io.github.khopland.tidemark.PartitionStatus;
import io.github.khopland.tidemark.source.FeedSource;
import io.github.khopland.tidemark.source.Page;
import io.github.khopland.tidemark.sql.JdbcFeedSource;
import io.github.khopland.tidemark.sql.JdbcRow;

import io.zonky.test.db.postgres.embedded.EmbeddedPostgres;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Reading a table with an identity column while transactions insert into it, which don't commit in the order of their ids. */
final class TableInUseTest {

    private static final String P = FeedSource.SINGLE;

    @RegisterExtension
    final FeedTester tester = FeedTester.of();

    @BeforeEach
    void table() throws SQLException {
        execute("CREATE TABLE orders (id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY, payload text NOT NULL)");
    }

    @Test
    void aRowThatCommitsAfterAHigherOneIsNotSkipped() throws Exception {
        List<String> seen = new CopyOnWriteArrayList<>();
        final class OrdersFeed implements FeedHandler<JdbcRow<String>> {
            @Override
            public FeedSource source() {
                return orders();
            }

            @Override
            public void onEntry(JdbcRow<String> row, FeedContext ctx) {
                seen.add(row.cursor() + " " + row.value());
            }
        }
        var feeds = tester.node(builder -> builder.handler(new OrdersFeed()));
        try (Connection slow = begin()) {
            insert(slow, "slow");
            execute("INSERT INTO orders (payload) VALUES ('fast')");
            tester.read(feeds);
            assertThat(seen).isEmpty();
            PartitionStatus waiting = feeds.feed("orders").status().partitions().getFirst();
            assertThat(waiting.lag()).isEqualTo(1);
            assertThat(waiting.failing()).isFalse();
            slow.commit();
        }
        feeds.pollNow();
        tester.read(feeds);
        assertThat(seen).containsExactly("1 slow", "2 fast");
    }

    @Test
    void aTransactionThatOnlyReadsOrIsRolledBackHoldsNothingBack() throws Exception {
        JdbcFeedSource<String> source = orders();
        try (Connection reader = begin(); Connection failed = begin(); Statement st = reader.createStatement()) {
            insert(failed, "never");
            execute("INSERT INTO orders (payload) VALUES ('there')");
            st.execute("SELECT * FROM orders FOR UPDATE");
            failed.rollback();
            assertThat(source.read(P, 0L, 10).entries()).extracting(JdbcRow::cursor).containsExactly(2L);
        }
    }

    @Test
    void aTableThatSomebodyAlwaysWritesToMovesOn() throws Exception {
        JdbcFeedSource<String> source = orders();
        Connection writing = begin();
        insert(writing, "0");
        long cursor = 0;
        for (int i = 1; i <= 3; i++) { // no read finds the table without a writer
            execute("INSERT INTO orders (payload) VALUES ('between')");
            cursor = source.read(P, cursor, 100).next();
            Connection next = begin();
            insert(next, "" + i);
            writing.commit();
            writing.close();
            writing = next;
        }
        cursor = source.read(P, cursor, 100).next();
        writing.rollback();
        writing.close();
        assertThat(cursor).as("up to the last that was seen before the writer began").isGreaterThanOrEqualTo(6);
    }

    @Test
    void manyWritersLoseAndRepeatNothing() throws Exception {
        int writers = 8;
        int each = 50;
        JdbcFeedSource<String> source = orders();
        List<Long> seen = new ArrayList<>();
        try (ExecutorService pool = Executors.newVirtualThreadPerTaskExecutor()) {
            List<Future<?>> writing = new ArrayList<>();
            for (int w = 0; w < writers; w++) {
                writing.add(pool.submit(() -> {
                    for (int i = 0; i < each; i++) {
                        try (Connection conn = begin()) {
                            insert(conn, "x");
                            Thread.sleep(ThreadLocalRandom.current().nextInt(4));
                            conn.commit();
                        }
                    }
                    return null;
                }));
            }
            long cursor = 0;
            boolean last = false;
            while (true) {
                Page<JdbcRow<String>, Long> page = source.read(P, cursor, 20);
                page.entries().forEach(row -> seen.add(row.cursor()));
                cursor = page.next();
                if (last && page.isEmpty()) {
                    break;
                }
                last = writing.stream().allMatch(Future::isDone);
            }
            for (Future<?> f : writing) {
                f.get();
            }
        }
        assertThat(seen).containsExactlyElementsOf(LongStream.rangeClosed(1, writers * each).boxed().toList());
    }

    @Test
    void whoeverWritesToAPartitionOfTheTableCounts() throws Exception {
        execute("CREATE SEQUENCE logs_id");
        execute("CREATE TABLE logs (id bigint DEFAULT nextval('logs_id'), kind int, payload text) PARTITION BY LIST (kind)");
        execute("CREATE TABLE logs_1 PARTITION OF logs FOR VALUES IN (1)");
        JdbcFeedSource<String> source = JdbcFeedSource.table(tester.dataSource(), "public.logs l", "l.id", rs -> rs.getString("payload"));
        try (Connection slow = begin(); Statement st = slow.createStatement()) {
            st.execute("INSERT INTO logs_1 (kind, payload) VALUES (1, 'slow')");
            execute("INSERT INTO logs (kind, payload) VALUES (1, 'fast')");
            assertThat(source.read(P, 0L, 10).isEmpty()).isTrue();
            slow.commit();
        }
        assertThat(source.read(P, 0L, 10).entries()).extracting(JdbcRow::value).containsExactly("slow", "fast");
    }

    @Test
    void theLatestRowIsOneThatNoneCanAppearBelow() throws Exception {
        execute("INSERT INTO orders (payload) VALUES ('first')");
        JdbcFeedSource<String> source = orders();
        assertThat(source.latest(P)).isEqualTo(1);
        try (Connection slow = begin()) {
            insert(slow, "slow");
            execute("INSERT INTO orders (payload) VALUES ('fast')");
            assertThat(source.latest(P)).isEqualTo(1);
            assertThatThrownBy(() -> orders().latest(P)).isInstanceOf(IllegalStateException.class).hasMessageContaining("isn't known until");
            slow.commit();
        }
        assertThat(source.latest(P)).isEqualTo(3);
    }

    @Test
    void aViewIsReadOnlyIfItsRowsAreSaidToCommitInOrder() throws Exception {
        execute("CREATE VIEW all_orders AS SELECT * FROM orders");
        execute("INSERT INTO orders (payload) VALUES ('a')");
        JdbcFeedSource<String> view = JdbcFeedSource.table(tester.dataSource(), "all_orders", "id", rs -> rs.getString("payload"));
        assertThatThrownBy(() -> view.read(P, 0L, 10)).isInstanceOf(IllegalStateException.class).hasMessageContaining("commitOrdered()");
        assertThat(view.commitOrdered().read(P, 0L, 10).entries()).extracting(JdbcRow::value).containsExactly("a");
        assertThat(view.commitOrdered().latest(P)).isEqualTo(1);
    }

    /** Preparing a transaction gives it another name in pg_locks. */
    @Test
    void aTransactionThatIsPreparedMeanwhileStillCounts() throws Exception {
        try (EmbeddedPostgres postgres = EmbeddedPostgres.builder().setServerConfig("max_prepared_transactions", "2").start();
             Connection slow = DriverManager.getConnection(postgres.getJdbcUrl("postgres", "postgres"));
             Connection other = DriverManager.getConnection(postgres.getJdbcUrl("postgres", "postgres"));
             Statement first = slow.createStatement();
             Statement second = other.createStatement()) {
            second.execute("CREATE TABLE orders (id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY, payload text NOT NULL)");
            JdbcFeedSource<String> source = JdbcFeedSource.table(postgres.getPostgresDatabase(), "orders", "id", rs -> rs.getString("payload"));
            first.execute("BEGIN");
            first.execute("INSERT INTO orders (payload) VALUES ('slow')");
            second.execute("INSERT INTO orders (payload) VALUES ('fast')");
            assertThat(source.read(P, 0L, 10).isEmpty()).isTrue();
            first.execute("PREPARE TRANSACTION 'p'");
            assertThat(source.read(P, 0L, 10).isEmpty()).isTrue();
            second.execute("COMMIT PREPARED 'p'");
            assertThat(source.read(P, 0L, 10).entries()).extracting(JdbcRow::value).containsExactly("slow", "fast");
        }
    }

    private JdbcFeedSource<String> orders() {
        return JdbcFeedSource.table(tester.dataSource(), "orders o", "o.id", rs -> rs.getString("payload"));
    }

    private Connection begin() throws SQLException {
        Connection conn = tester.dataSource().getConnection();
        conn.setAutoCommit(false);
        return conn;
    }

    private static void insert(Connection conn, String payload) throws SQLException {
        try (Statement st = conn.createStatement()) {
            st.execute("INSERT INTO orders (payload) VALUES ('" + payload + "')");
        }
    }

    private void execute(String sql) throws SQLException {
        try (Connection conn = tester.dataSource().getConnection(); Statement st = conn.createStatement()) {
            st.execute(sql);
        }
    }
}
