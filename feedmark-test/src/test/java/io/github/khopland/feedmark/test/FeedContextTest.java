package io.github.khopland.feedmark.test;

import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

import io.github.khopland.feedmark.FeedContext;
import io.github.khopland.feedmark.FeedHandler;
import io.github.khopland.feedmark.FeedName;
import io.github.khopland.feedmark.FeedOptions;
import io.github.khopland.feedmark.PoisonPolicy;
import io.github.khopland.feedmark.source.FeedSource;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import static org.assertj.core.api.Assertions.assertThat;

/** What another library can add to a page: work before and after its commit, and an object of its own. */
final class FeedContextTest {

    /** As a library may do: gathers rows, and writes them all at once. */
    private static final class Outbox {
        private final List<String> rows = new ArrayList<>();

        Outbox(FeedContext ctx) {
            ctx.beforeCommit(conn -> {
                try (PreparedStatement insert = conn.prepareStatement("INSERT INTO outbox SELECT unnest(?::text[])")) {
                    insert.setArray(1, conn.createArrayOf("text", rows.toArray()));
                    insert.executeUpdate();
                }
            });
        }

        void add(String row) {
            rows.add(row);
        }
    }

    private final MemoryFeed<String> source = MemoryFeed.of();
    private final List<String> after = new CopyOnWriteArrayList<>();

    @RegisterExtension
    final FeedTester tester = FeedTester.of(feeds -> feeds.handler(new Entries()).context(Outbox.class, Outbox::new));

    @BeforeEach
    void createTable() throws Exception {
        try (var conn = tester.dataSource().getConnection(); var statement = conn.createStatement()) {
            statement.execute("CREATE TABLE outbox (entry text CHECK (entry <> 'refused'))");
        }
    }

    @Test
    void workBeforeAndAfterTheCommitGoesWithThePage() throws Exception {
        source.append(List.of("a", "b", "c"));
        tester.read();
        assertThat(outbox()).containsExactly("a", "b", "c");
        assertThat(after).containsExactly("a", "b", "c");
    }

    @Test
    void workOfAnEntryThatFailsIsDroppedWithIt() throws Exception {
        source.append(List.of("a", "bad", "b", "c"));
        tester.read();
        assertThat(outbox()).containsExactlyInAnyOrder("a", "b", "c", "rejected bad");
        assertThat(after).containsExactly("a", "b", "c");
        assertThat(tester.feed("entries").status().partitions().getFirst().itemsRejected()).isEqualTo(1);
    }

    @Test
    void anEntryWhoseWorkFailsBeforeTheCommitIsRejectedAlone() throws Exception {
        source.append(List.of("a", "refused", "b"));
        tester.read();
        assertThat(outbox()).containsExactlyInAnyOrder("a", "b", "rejected refused");
        assertThat(after).containsExactly("a", "b");
    }

    @Test
    void whatFailsAfterTheCommitChangesNothing() throws Exception {
        source.append(List.of("throws later", "a"));
        tester.read();
        assertThat(outbox()).containsExactly("throws later", "a");
        assertThat(after).containsExactly("a");
        assertThat(tester.feed("entries").status().partitions().getFirst().failures()).isZero();
    }

    private List<String> outbox() throws Exception {
        try (var conn = tester.dataSource().getConnection(); var statement = conn.createStatement();
             ResultSet rs = statement.executeQuery("SELECT entry FROM outbox")) {
            List<String> rows = new ArrayList<>();
            while (rs.next()) {
                rows.add(rs.getString(1));
            }
            return rows;
        }
    }

    @FeedName("entries")
    private final class Entries implements FeedHandler<String> {
        @Override
        public FeedSource source() {
            return source;
        }

        @Override
        public void configure(FeedOptions.Builder options) {
            options.pollInterval(Duration.ofHours(1)).poisonPolicy(PoisonPolicy.DEAD_LETTER);
        }

        @Override
        public void onEntry(String entry, FeedContext ctx) {
            ctx.get(Outbox.class).add(entry);
            ctx.afterCommit(() -> {
                if (entry.equals("throws later")) {
                    throw new IllegalStateException("too late");
                }
                after.add(entry);
            });
            if (entry.equals("bad")) {
                throw new IllegalArgumentException("bad");
            }
        }

        @Override
        public void onDeadLetter(String entry, Exception error, FeedContext ctx) {
            ctx.get(Outbox.class).add("rejected " + entry);
        }
    }
}
