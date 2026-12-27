package io.github.khopland.tidemark.test;

import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.CopyOnWriteArrayList;

import io.github.khopland.tidemark.FeedContext;
import io.github.khopland.tidemark.FeedEvent;
import io.github.khopland.tidemark.FeedHandler;
import io.github.khopland.tidemark.FeedHistoryEntry;
import io.github.khopland.tidemark.FeedName;
import io.github.khopland.tidemark.FeedOptions;
import io.github.khopland.tidemark.FeedPublication;
import io.github.khopland.tidemark.FeedSchema;
import io.github.khopland.tidemark.Feeds;
import io.github.khopland.tidemark.PartitionStatus;
import io.github.khopland.tidemark.PublishedFeed;
import io.github.khopland.tidemark.ReplayStatus;
import io.github.khopland.tidemark.source.Bounded;
import io.github.khopland.tidemark.source.CursorCodec;
import io.github.khopland.tidemark.source.CursorSource;
import io.github.khopland.tidemark.source.FeedSource;
import io.github.khopland.tidemark.source.Page;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.tuple;

/** The tables of Varde 0.3.0 are taken over where they are, with everything in them. */
final class FromVardeTest {

    interface Orders extends PublishedFeed<String> {}

    private final TestDatabase database = TestDatabase.empty();
    private final MemoryFeed<String> source = MemoryFeed.partitioned("a", "b");
    private final List<String> read = new CopyOnWriteArrayList<>();
    private final List<FeedEvent<String>> sent = new CopyOnWriteArrayList<>();

    @BeforeEach
    void tablesOfVarde() throws Exception {
        execute("CREATE SCHEMA varde");
        try (InputStream script = Objects.requireNonNull(getClass().getResourceAsStream("varde-0.3.0.sql"))) {
            execute(new String(script.readAllBytes(), StandardCharsets.UTF_8));
        } catch (IOException e) {
            throw new IllegalStateException(e);
        }
        // Partition a has read 2 of 4 entries, b is paused at 1, and a replay of a is halfway
        execute("""
            INSERT INTO varde.feed (feed_name, partition_name, version, cursor_value, items_ingested, history) VALUES
                ('news', '', 0, NULL, 0, '[{"id": 1, "partitionName": "b", "action": "PAUSE", "detail": "ops: too fast", "occurredAt": "2026-12-01T10:00:00Z"}]'),
                ('news', 'a', 7, '2', 2, '[]')""");
        execute("INSERT INTO varde.feed (feed_name, partition_name, version, cursor_value, paused_at, paused_reason, paused_by)"
            + " VALUES ('news', 'b', 3, '1', now(), 'too fast', 'ops')");
        execute("INSERT INTO varde.feed (feed_name, partition_name, version, cursor_value, lower_cursor, upper_cursor, items_ingested, replay_of)"
            + " VALUES ('news', '~replay/r1', 2, '1', '0', '2', 1, 'a')");
        execute("INSERT INTO varde.feed_seen_key SELECT id, now(), 'a4' FROM varde.feed WHERE partition_name = 'a'");
        // Two events are numbered and a third isn't yet; the sink has sent the first
        execute("INSERT INTO varde.feed (feed_name, partition_name, last_position, last_published_at) VALUES ('~orders', '', 2, now() - interval '1 minute')");
        execute("INSERT INTO varde.feed (feed_name, partition_name, cursor_value) VALUES ('orders-to-list', '', NULL), ('orders-to-list', '0', '1')");
        execute("INSERT INTO varde.feed_event (log, position, event_id, appended_at, published_at, content_type, payload)"
            + " SELECT id, n, gen_random_uuid(), now(), now() - interval '1 minute' * (3 - n), 'text', convert_to('e' || n, 'UTF8')"
            + " FROM varde.feed, generate_series(1, 2) n WHERE feed_name = '~orders'");
        execute("INSERT INTO varde.feed_event (log, event_id, appended_at, content_type, payload)"
            + " SELECT id, gen_random_uuid(), now(), 'text', convert_to('e3', 'UTF8') FROM varde.feed WHERE feed_name = '~orders'");
        source.appendTo("a", List.of("a1", "a2", "a3", "a4", "a5"));
        source.appendTo("b", List.of("b1", "b2"));
    }

    @AfterEach
    void close() {
        database.close();
    }

    @Test
    void positionsKeysReplaysPausesAndEventsAreKept() throws Exception {
        try (Feeds feeds = Feeds.builder(database.dataSource()).schema("varde").readInBackground(false)
                .handler(new News())
                .publish(FeedPublication.of(Orders.class).to("list", sent::addAll))
                .build()) {
            feeds.start();
            feeds.publisher(Orders.class).append(null, "e4");
            feeds.pollNow();
            feeds.readDue();

            assertThat(read).as("after the position, without the known key, and the rest of the replay")
                .containsExactlyInAnyOrder("a3", "a5", "replay r1: a2");
            assertThat(sent).extracting(FeedEvent::value).containsExactly("e2", "e3", "e4");
            assertThat(sent).extracting(FeedEvent::position).containsExactly(2L, 3L, 4L);
            assertThat(feeds.feed("news").status().partitions()).extracting(PartitionStatus::partition, PartitionStatus::cursor,
                PartitionStatus::itemsIngested, PartitionStatus::pausedBy).containsExactly(
                    tuple("a", "5", 4L, null), tuple("b", "1", 0L, "ops"));
            assertThat(feeds.feed("news").replays()).singleElement().satisfies(replay -> {
                assertThat(replay.state()).isEqualTo(ReplayStatus.State.COMPLETED);
                assertThat(replay.itemsReplayed()).isEqualTo(2);
            });
            assertThat(feeds.feed("news").history(10)).extracting(FeedHistoryEntry::action).containsExactly("PAUSE");

            feeds.feed("news").partition("b").resume();
            feeds.readDue();
            assertThat(read).endsWith("b2").doesNotContain("b1");
        }
    }

    @Test
    void theScriptCanBeRunAgainAndLeavesTheOldTablesAsTheyWere() throws Exception {
        String rows = "SELECT string_agg(concat_ws('|', id, feed_name, partition_name, version, cursor_value, paused_at), ',' ORDER BY id) FROM varde.feed";
        String before = one(rows);
        FeedSchema.migrate(database.dataSource(), "varde");
        for (FeedSchema.Script script : FeedSchema.scripts("varde")) {
            execute(script.sql());
        }
        assertThat(one(rows)).isEqualTo(before);
        assertThat(one("SELECT count(*) FROM varde.feed WHERE lease_id IS NULL AND leased_until IS NULL AND next_poll_at IS NULL"))
            .isEqualTo(one("SELECT count(*) FROM varde.feed"));
    }

    private void execute(String sql) throws SQLException {
        try (Connection conn = database.dataSource().getConnection(); Statement statement = conn.createStatement()) {
            statement.execute(sql);
        }
    }

    private String one(String sql) throws SQLException {
        try (Connection conn = database.dataSource().getConnection(); Statement statement = conn.createStatement();
             ResultSet rs = statement.executeQuery(sql)) {
            rs.next();
            return rs.getString(1);
        }
    }

    /** A replay needs a source that knows the order of its cursors. */
    private final class Numbered implements CursorSource<String, Long>, Bounded<String, Long> {
        @Override
        public List<String> partitions() {
            return source.partitions();
        }

        @Override
        public CursorCodec<Long> cursors() {
            return source.cursors();
        }

        @Override
        public Long beginning(String partition) {
            return source.beginning(partition);
        }

        @Override
        public Page<String, Long> read(String partition, Long cursor, int max) {
            return source.read(partition, cursor, max);
        }

        @Override
        public Long after(String partition, String entry) {
            return Long.parseLong(entry.substring(1));
        }
    }

    @FeedName("news")
    private final class News implements FeedHandler<String> {
        @Override
        public FeedSource source() {
            return new Numbered();
        }

        @Override
        public String dedupKey(String entry) {
            return entry;
        }

        @Override
        public void configure(FeedOptions.Builder options) {
            options.pollInterval(Duration.ofHours(1));
        }

        @Override
        public void onEntry(String entry, FeedContext ctx) {
            String line = ctx.replayId() == null ? entry : "replay " + ctx.replayId() + ": " + entry;
            ctx.afterCommit(() -> read.add(line));
        }
    }
}
