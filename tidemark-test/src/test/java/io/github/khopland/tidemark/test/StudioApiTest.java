package io.github.khopland.tidemark.test;

import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;

import io.github.khopland.tidemark.FeedSpec;
import io.github.khopland.tidemark.PartitionStatus;
import io.github.khopland.tidemark.studio.TidemarkStudio;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

import static org.assertj.core.api.Assertions.assertThat;

/** What the page of Studio asks for, and does. */
final class StudioApiTest {

    private final MemoryFeed<String> source = MemoryFeed.partitioned("eu", "us");

    @RegisterExtension
    final FeedTester tester = FeedTester.of(FeedSpec.named("orders").from(source).upstream("shop").forEach((entry, _) -> {
        if (entry.value().equals("bad")) {
            throw new IllegalStateException("not \"good\"");
        }
    }));

    @Test
    void theOverviewTellsWhatIsWrongAndSinceWhen() {
        source.appendTo("eu", List.of("bad")).appendTo("us", List.of("good"));
        tester.read();
        tester.feed("orders").partition("us").pause("maintenance", "kari");

        JsonNode overview = json("/api/overview");
        assertThat(overview.path("health").asString()).isEqualTo("DOWN");
        assertThat(overview.path("at").asString()).isNotEmpty();
        assertThat(overview.path("error").isNull()).isTrue();
        assertThat(overview.path("problems").valueStream().map(p -> p.path("partition").asString() + " " + p.path("kind").asString()))
            .containsExactlyInAnyOrder("eu FAILING", "us PAUSED");

        JsonNode feed = overview.path("feeds").path(0);
        assertThat(feed.path("source").asString()).isEqualTo("In memory");
        assertThat(feed.path("poisonPolicy").asString()).isEqualTo("HALT");
        assertThat(feed.path("pollIntervalMs").asLong()).isEqualTo(5_000);
        assertThat(feed.path("deduplicated").asBoolean()).isFalse();

        JsonNode eu = partition(feed, "eu");
        assertThat(eu.path("failingSince").asString()).isNotEmpty();
        assertThat(eu.path("lastError").asString()).contains("not \"good\"");
        assertThat(eu.path("partitionPaused").asBoolean()).isFalse();
        JsonNode us = partition(feed, "us");
        assertThat(us.path("failingSince").isNull()).isTrue();
        assertThat(us.path("lastMovedAt").asString()).isNotEmpty();
        assertThat(us.path("pausedBy").asString()).isEqualTo("kari");
        assertThat(us.path("pausedReason").asString()).isEqualTo("maintenance");
    }

    @Test
    void anActionCanBeForOnePartition() {
        source.appendTo("eu", List.of("a", "b")).appendTo("us", List.of("a", "b"));
        tester.read();

        act("pause", Map.of("partition", "eu", "reason", "maintenance"));
        assertThat(status("eu").partitionPaused()).isTrue();
        assertThat(status("us").paused()).isFalse();
        act("resume", Map.of("partition", "eu"));
        assertThat(status("eu").paused()).isFalse();

        act("seek", Map.of("partition", "us", "position", "1"));
        assertThat(status("us").cursor()).isEqualTo("1");
        assertThat(status("eu").cursor()).isEqualTo("2");

        act("reset", Map.of("partition", "eu"));
        assertThat(status("eu").cursor()).isEqualTo("0");
        assertThat(status("us").cursor()).isEqualTo("1");

        act("seek", Map.of("position", "LATEST"));
        assertThat(status("eu").cursor()).isEqualTo("2");
        assertThat(status("us").cursor()).isEqualTo("2");
    }

    private PartitionStatus status(String partition) {
        return tester.feed("orders").status().partitions().stream().filter(p -> p.partition().equals(partition)).findFirst().orElseThrow();
    }

    private static JsonNode partition(JsonNode feed, String name) {
        return feed.path("partitions").valueStream().filter(p -> p.path("name").asString().equals(name)).findFirst().orElseThrow();
    }

    private void act(String action, Map<String, String> query) {
        assertThat(new TidemarkStudio(tester.feeds()).handle("POST", "/api/feeds/orders/" + action, query, "kari").status()).isEqualTo(200);
    }

    private JsonNode json(String path) {
        TidemarkStudio.Response response = new TidemarkStudio(tester.feeds()).handle("GET", path, Map.of());
        assertThat(response.status()).isEqualTo(200);
        return JsonMapper.shared().readTree(new String(response.body(), StandardCharsets.UTF_8));
    }
}
