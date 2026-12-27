package io.github.khopland.tidemark;

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import io.github.khopland.tidemark.test.FeedTester;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.extension.RegisterExtension;

import static org.assertj.core.api.Assertions.assertThat;

/** Old deduplication keys go away, but not one that a page has just seen again. */
@Timeout(60)
final class FeedKeyCleanupTest {

    @RegisterExtension
    final FeedTester tester = FeedTester.of();

    @Test
    void aKeySeenAgainWhileTheCleanupWaitsForItStays() throws Exception {
        FeedStore store = new FeedStore(new Db(tester.dataSource(), "tidemark", () -> Duration.ZERO));
        try (Connection page = tester.dataSource().getConnection(); Connection other = tester.dataSource().getConnection();
                Statement st = other.createStatement()) {
            st.execute("INSERT INTO tidemark.feed (feed_name, partition_name) VALUES ('f', ''), ('f', 'p')");
            FeedRow row = Objects.requireNonNull(store.row("f", "p"));
            st.execute("INSERT INTO tidemark.feed_seen_key (scope, seen_at, dedup_key) SELECT " + row.id()
                + ", now() - interval '10 days', k FROM unnest(ARRAY['gone', 'seen again']) k");

            page.setAutoCommit(false);
            assertThat(store.claimKeys(page, row, List.of("seen again"), Duration.ofDays(1))).isEmpty();
            CompletableFuture<Void> cleanup = CompletableFuture.runAsync(() -> store.pruneKeys(row, "", Duration.ofDays(5)));
            while (count(st, "pg_stat_activity WHERE wait_event_type = 'Lock' AND datname = current_database()") == 0) {
                assertThat(cleanup).isNotDone();
                Thread.onSpinWait();
            }
            page.commit();
            cleanup.get(30, TimeUnit.SECONDS);

            assertThat(count(st, "tidemark.feed_seen_key WHERE dedup_key = 'seen again'")).isOne();
            assertThat(count(st, "tidemark.feed_seen_key")).isOne();
        }
    }

    private static long count(Statement st, String rows) throws SQLException {
        try (ResultSet rs = st.executeQuery("SELECT count(*) FROM " + rows)) {
            assertThat(rs.next()).isTrue();
            return rs.getLong(1);
        }
    }
}
