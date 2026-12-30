package io.github.khopland.tidemark;

import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

import io.github.khopland.tidemark.test.TestDatabase;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

final class FeedSchemaTest {

    @Test
    void severalNodesMayCreateTheTablesAtOnce() throws Exception {
        try (TestDatabase database = TestDatabase.empty(); ExecutorService nodes = Executors.newVirtualThreadPerTaskExecutor()) {
            List<Future<?>> starting = new ArrayList<>();
            for (int i = 0; i < 8; i++) {
                starting.add(nodes.submit(() -> FeedSchema.migrate(database.dataSource(), "orders")));
            }
            for (Future<?> node : starting) {
                node.get();
            }
            FeedSchema.check(database.dataSource(), "orders");
        }
    }

    @Test
    void aStartWithoutTablesSaysWhatToDo() {
        try (TestDatabase database = TestDatabase.empty();
             Feeds feeds = Feeds.builder(database.dataSource()).migrateSchema(false).build()) {
            assertThatThrownBy(feeds::start).isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("version 0").hasMessageContaining("FeedSchema.migrate");
        }
    }

    @Test
    void coreSchemaCreatesOnlyCoreTablesWithoutPublishing() throws Exception {
        try (TestDatabase database = TestDatabase.empty();
             Feeds feeds = Feeds.builder(database.dataSource()).build()) {
            feeds.start();
            List<String> tables = new ArrayList<>();
            try (var conn = database.dataSource().getConnection();
                 var ps = conn.prepareStatement(
                     "SELECT tablename FROM pg_tables WHERE schemaname = 'tidemark' ORDER BY tablename");
                 var rs = ps.executeQuery()) {
                while (rs.next()) {
                    tables.add(rs.getString(1));
                }
            }
            assertThat(tables).containsExactly("feed", "feed_issue", "feed_schema_version", "feed_seen_key");
        }
    }

    @Test
    void theScriptsAreForTheSchemaAskedFor() {
        assertThat(FeedSchema.scripts("orders")).allSatisfy(script -> assertThat(script.sql()).contains("\"orders\".feed_")
            .doesNotContain("tidemark."));
        assertThatThrownBy(() -> FeedSchema.scripts("no; DROP")).isInstanceOf(IllegalArgumentException.class);
    }

    /** A database that has run a script doesn't run it again, so a change to it would never get there. */
    @Test
    void aReleasedScriptNeverChanges() throws Exception {
        List<String> now = new ArrayList<>();
        for (FeedSchema.Script script : FeedSchema.scripts(FeedSchema.DEFAULT_NAME)) {
            byte[] hash = MessageDigest.getInstance("SHA-256").digest(resource("schema/" + script.name() + ".sql"));
            now.add(HexFormat.of().formatHex(hash) + "  " + script.name() + ".sql");
        }
        List<String> released = new String(resource("released-scripts.txt"), StandardCharsets.UTF_8).lines()
            .filter(line -> !line.startsWith("#")).toList();
        assertThat(now).containsAll(released);
    }

    private static byte[] resource(String name) throws Exception {
        try (InputStream in = Objects.requireNonNull(FeedSchema.class.getResourceAsStream(name), name)) {
            return in.readAllBytes();
        }
    }
}
