package io.github.khopland.tidemark.test;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import java.util.stream.IntStream;

import io.github.khopland.tidemark.FeedContext;
import io.github.khopland.tidemark.FeedHandler;
import io.github.khopland.tidemark.FeedName;
import io.github.khopland.tidemark.FeedOptions;
import io.github.khopland.tidemark.Feeds;
import io.github.khopland.tidemark.source.FeedSource;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.extension.RegisterExtension;

import static org.assertj.core.api.Assertions.assertThat;

/** Several nodes read the same partitions in the background while some of them lose the network, stop and start. */
@Timeout(120)
final class ManyNodesTest {

    private static final List<String> PARTITIONS = List.of("p0", "p1", "p2", "p3", "p4", "p5");
    private static final int NODES = 3;
    private static final int ROUNDS = 40;
    private static final int PER_ROUND = 5;

    private final MemoryFeed<String> source = MemoryFeed.partitioned(PARTITIONS.toArray(String[]::new));

    @RegisterExtension
    final FeedTester tester = FeedTester.of();

    private final class Node {
        private final FlakyDataSource network = new FlakyDataSource(tester.database().newPool(8));
        private Feeds feeds = start();

        private Feeds start() {
            return tester.node(network, builder -> builder.handler(new Copy()).readInBackground(true)
                .lease(Duration.ofMillis(500)).shutdownTimeout(Duration.ofMillis(200)));
        }

        void restart() {
            feeds.close();
            network.restore();
            feeds = start();
        }
    }

    @Test
    void eachEntryIsHandledOnceAndInOrder() throws Exception {
        try (Connection conn = tester.dataSource().getConnection(); Statement statement = conn.createStatement()) {
            statement.execute("CREATE TABLE seen (nr bigint GENERATED ALWAYS AS IDENTITY, partition text, entry int)");
        }
        long seed = System.nanoTime();
        Random random = new Random(seed);
        List<Node> nodes = new ArrayList<>();
        for (int i = 0; i < NODES; i++) {
            nodes.add(new Node());
        }
        for (int round = 0; round < ROUNDS; round++) {
            int from = round * PER_ROUND;
            for (String partition : PARTITIONS) {
                source.appendTo(partition, IntStream.range(from, from + PER_ROUND).mapToObj(Integer::toString).toList());
            }
            Node node = nodes.get(random.nextInt(NODES));
            switch (random.nextInt(5)) {
                case 0 -> node.network.cut();
                case 1 -> node.network.loseNextCommitAnswer();
                case 2 -> node.restart();
                default -> node.network.restore();
            }
            Thread.sleep(random.nextInt(50));
        }
        nodes.forEach(node -> node.network.restore());

        int all = ROUNDS * PER_ROUND;
        FailoverTest.await(() -> count() >= all * PARTITIONS.size());
        nodes.forEach(node -> node.feeds.close());
        for (String partition : PARTITIONS) {
            assertThat(seen(partition)).as("%s, with seed %d", partition, seed)
                .containsExactlyElementsOf(IntStream.range(0, all).boxed().toList());
        }
    }

    private int count() {
        try (Connection conn = tester.dataSource().getConnection(); Statement statement = conn.createStatement();
             ResultSet rs = statement.executeQuery("SELECT count(*) FROM seen")) {
            rs.next();
            return rs.getInt(1);
        } catch (SQLException e) {
            throw new IllegalStateException(e);
        }
    }

    private List<Integer> seen(String partition) throws SQLException {
        try (Connection conn = tester.dataSource().getConnection();
             PreparedStatement ps = conn.prepareStatement("SELECT entry FROM seen WHERE partition = ? ORDER BY nr")) {
            ps.setString(1, partition);
            List<Integer> entries = new ArrayList<>();
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    entries.add(rs.getInt(1));
                }
            }
            return entries;
        }
    }

    @FeedName("copy")
    private final class Copy implements FeedHandler<String> {
        @Override
        public FeedSource source() {
            return source;
        }

        @Override
        public void configure(FeedOptions.Builder options) {
            options.pageSize(7).concurrency(4).pollInterval(Duration.ofMillis(5))
                .retryBackoff(Duration.ofMillis(10), Duration.ofMillis(50));
        }

        @Override
        public void onEntry(String entry, FeedContext ctx) throws SQLException {
            try (PreparedStatement insert = ctx.connection().prepareStatement("INSERT INTO seen (partition, entry) VALUES (?, ?)")) {
                insert.setString(1, ctx.partition());
                insert.setInt(2, Integer.parseInt(entry));
                insert.executeUpdate();
            }
        }
    }
}
