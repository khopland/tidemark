package io.github.khopland.feedmark;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

import io.github.khopland.feedmark.test.TestDatabase;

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
    void theScriptsAreForTheSchemaAskedFor() {
        assertThat(FeedSchema.scripts("orders")).allSatisfy(script -> assertThat(script.sql()).contains("\"orders\".feed ")
            .doesNotContain("feedmark."));
        assertThatThrownBy(() -> FeedSchema.scripts("no; DROP")).isInstanceOf(IllegalArgumentException.class);
    }
}
