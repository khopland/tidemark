package io.github.khopland.tidemark.test;

import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.Statement;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;

import io.github.khopland.tidemark.DedupScope;
import io.github.khopland.tidemark.FeedDirection;
import io.github.khopland.tidemark.FeedEvent;
import io.github.khopland.tidemark.FeedSpec;
import io.github.khopland.tidemark.Feeds;
import io.github.khopland.tidemark.PoisonPolicy;
import io.github.khopland.tidemark.Position;
import io.github.khopland.tidemark.ShadowComparator;
import io.github.khopland.tidemark.publish.FeedPublication;
import io.github.khopland.tidemark.publish.PublishedFeed;
import io.github.khopland.tidemark.publish.PublishedFeedReader;
import io.github.khopland.tidemark.publish.PublishedFeeds;
import io.github.khopland.tidemark.studio.TidemarkStudio;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * End-to-end verification of feed lifecycle and cutover primitives:
 * initialPosition / seedIfAbsent, external-baseline shadow promotion across nodes,
 * transactional reset callbacks, FeedContext.isBackward + crash-safe DedupScope.RUN,
 * PublishedFeedReader + keepForever retention, and Studio operator endpoints/auth.
 */
final class MigrationFeaturesTest {

    interface DomainEvents extends PublishedFeed<String> {}

    @RegisterExtension
    final FeedTester tester = FeedTester.of();

    @Test
    void initialPositionAndSeedIfAbsentSeedOnceWithoutOverwritingProgress() {
        MemoryFeed<String> sourceA = MemoryFeed.<String>of().append(List.of("e1", "e2", "e3", "e4"));
        MemoryFeed<String> sourceB = MemoryFeed.<String>of().append(List.of("b1", "b2", "b3", "b4"));
        List<String> seenA = new CopyOnWriteArrayList<>();
        List<String> seenB = new CopyOnWriteArrayList<>();

        FeedSpec<String> specA = FeedSpec.named("seeded-spec")
            .from(sourceA)
            .initialPosition(() -> Position.cursor("2"))
            .forEach((e, ctx) -> ctx.afterCommit(() -> seenA.add(e.value())));

        FeedSpec<String> specB = FeedSpec.named("seeded-client")
            .from(sourceB)
            .startPaused(true)
            .forEach((e, ctx) -> ctx.afterCommit(() -> seenB.add(e.value())));

        try (Feeds node1 = tester.node(b -> b.spec(specA).spec(specB))) {
            // initialPosition skips e1, e2 and reads e3, e4
            tester.read(node1);
            assertThat(seenA).containsExactly("e3", "e4");

            // seedIfAbsent on an untouched partition seeds it to 2
            assertThat(node1.feed("seeded-client").seedIfAbsent(Position.cursor("2"))).isTrue();
            node1.feed("seeded-client").resume();
            tester.read(node1);
            assertThat(seenB).containsExactly("b3", "b4");

            // Calling seedIfAbsent again after progress returns false and never overwrites cursor
            assertThat(node1.feed("seeded-client").seedIfAbsent(Position.cursor("0"))).isFalse();
            assertThat(node1.feed("seeded-client").status().partitions().getFirst().cursor()).isEqualTo("4");
        }

        // Restarting a second node with initialPosition must NOT overwrite existing cursor 4
        sourceA.append("e5");
        try (Feeds node2 = tester.node(b -> b.spec(specA))) {
            tester.read(node2);
            assertThat(seenA).containsExactly("e3", "e4", "e5");
        }
    }

    @Test
    void externalBaselineShadowPromotesPersistedStateAcrossNodesAndDisablesDryRun() throws Exception {
        try (Connection c = tester.dataSource().getConnection(); Statement s = c.createStatement()) {
            s.execute("CREATE TABLE ext_shadow_out (val text PRIMARY KEY)");
        }
        MemoryFeed<String> source = MemoryFeed.<String>of().append(List.of("e1", "e2"));

        FeedSpec<String> shadowSpec = FeedSpec.named("migrating-feed")
            .from(source)
            .shadowOf("external-legacy-feed", ShadowComparator.comparing(
                e -> e.value(),
                e -> e.value().equals("e2") ? "changed-e2" : e.value()))
            .dryRunRollback(true)
            .forEach((entry, ctx) -> ctx.update("INSERT INTO ext_shadow_out (val) VALUES (?)", entry.value()));

        try (Feeds node1 = tester.node(b -> b.spec(shadowSpec))) {
            tester.read(node1);
            assertThat(readValues("ext_shadow_out")).isEmpty();
            assertThat(node1.shadowDiffs("migrating-feed", 10)).hasSize(1);

            // External baseline ("external-legacy-feed") is NOT registered in Tidemark: 2-arg promoteShadow succeeds!
            node1.promoteShadow("migrating-feed", "ops-lead");
        }

        // Second node with identical dryRunRollback(true) spec picks up shadow_promoted=true from Postgres and commits!
        source.append("e3");
        try (Feeds node2 = tester.node(b -> b.spec(shadowSpec))) {
            node2.feed("migrating-feed").pollNow();
            tester.read(node2);
            assertThat(readValues("ext_shadow_out")).containsExactly("e3");
        }
    }

    @Test
    void onResetTxRunsAtomicallyWithResetAndRollsBackOnError() throws Exception {
        try (Connection c = tester.dataSource().getConnection(); Statement s = c.createStatement()) {
            s.execute("CREATE TABLE projection (val text PRIMARY KEY)");
        }
        MemoryFeed<String> source = MemoryFeed.<String>of().append(List.of("a", "b"));
        AtomicBoolean failReset = new AtomicBoolean(true);

        FeedSpec<String> spec = FeedSpec.named("resettable")
            .from(source)
            .onResetTx((_, conn) -> {
                try (Statement st = conn.createStatement()) {
                    st.executeUpdate("DELETE FROM projection");
                }
                if (failReset.get()) {
                    throw new IllegalStateException("reset aborted");
                }
            })
            .forEach((entry, ctx) -> ctx.update("INSERT INTO projection (val) VALUES (?)", entry.value()));

        try (Feeds node = tester.node(b -> b.spec(spec))) {
            tester.read(node);
            assertThat(readValues("projection")).containsExactly("a", "b");
            assertThat(node.feed("resettable").status().partitions().getFirst().cursor()).isEqualTo("2");

            // Failing onResetTx rolls back BOTH the DELETE and the cursor reset
            assertThatThrownBy(() -> node.feed("resettable").reset())
                .hasRootCauseMessage("reset aborted");
            assertThat(readValues("projection")).containsExactly("a", "b");
            assertThat(node.feed("resettable").status().partitions().getFirst().cursor()).isEqualTo("2");

            // Succeeding onResetTx atomically clears projection and resets cursor so feed replays cleanly
            failReset.set(false);
            node.feed("resettable").reset();
            assertThat(readValues("projection")).isEmpty();
            assertThat(node.feed("resettable").status().partitions().getFirst().cursor()).isEqualTo("0");

            tester.read(node);
            assertThat(readValues("projection")).containsExactly("a", "b");
        }
    }

    @Test
    void isBackwardAndRunScopedDedupSurviveNodeCrashDuringBackwardThenForward() throws Exception {
        // Items with duplicate keys ("k1", "k2") across 3 pages of size 2:
        // backward order: k1:6, k2:5 | k1:4, k3:3 | k2:2, k1:1
        MemoryFeed<String> source = MemoryFeed.<String>of()
            .append(List.of("k1:1", "k2:2", "k3:3", "k1:4", "k2:5", "k1:6"));
        List<String> log = new CopyOnWriteArrayList<>();
        AtomicBoolean crashOnSecondPage = new AtomicBoolean(true);

        FeedSpec<String> spec = FeedSpec.named("bwd-crash")
            .from(source)
            .direction(FeedDirection.BACKWARD_THEN_FORWARD)
            .dedupBy(e -> e.value().substring(0, 2))
            .options(o -> o.pageSize(2).dedupScope(DedupScope.RUN))
            .forEachPage((entries, ctx) -> {
                if (crashOnSecondPage.get() && entries.stream().anyMatch(e -> e.value().equals("k3:3"))) {
                    throw new IllegalStateException("pod crashed mid-backward");
                }
                for (var e : entries) {
                    String tag = (ctx.isBackward() ? "B:" : "F:") + e.value();
                    ctx.afterCommit(() -> log.add(tag));
                }
            });

        // Node 1 commits page 1 (k1:6, k2:5) then fails/crashes on page 2
        try (Feeds node1 = tester.node(b -> b.spec(spec))) {
            tester.read(node1);
            assertThat(log).containsExactly("B:k1:6", "B:k2:5");
        }

        // Node 2 takes over after backoff, resumes backward scan using persisted RUN dedup keys
        crashOnSecondPage.set(false);
        tester.advanceClock(Duration.ofSeconds(10));
        try (Feeds node2 = tester.node(b -> b.spec(spec))) {
            node2.feed("bwd-crash").pollNow();
            tester.read(node2);
            // Only k3:3 is new; k1:4, k2:2, k1:1 were deduped even across pod crash!
            assertThat(log).containsExactly("B:k1:6", "B:k2:5", "B:k3:3");
            assertThat(node2.feed("bwd-crash").status().partitions().getFirst().initialScanDone()).isTrue();

            // Forward phase starts cleanly from initial latest (6) with isBackward() == false and RUN keys cleared
            source.append("k1:7");
            node2.feed("bwd-crash").pollNow();
            tester.read(node2);
            assertThat(log).containsExactly("B:k1:6", "B:k2:5", "B:k3:3", "F:k1:7");
        }
    }

    @Test
    void publishedFeedReaderAndKeepForeverRetention() throws Exception {
        PublishedFeeds published = PublishedFeeds.builder(tester.dataSource())
            .publish(FeedPublication.of(DomainEvents.class).keepForever())
            .build();

        try (Feeds feeds = tester.node(b -> b.keeperInterval(Duration.ofMillis(50)).extension(published))) {
            PublishedFeedReader<String> reader = published.reader(DomainEvents.class);
            assertThat(reader.latestPosition()).isZero();
            assertThat(reader.trimmedPosition()).isZero();
            assertThat(reader.readForward(0, 10).events()).isEmpty();

            DomainEvents pub = published.publisher(DomainEvents.class);
            pub.append("k1", "v1");
            pub.append("k2", "v2");
            pub.append("k3", "v3");
            pub.append("k4", "v4");

            assertThat(reader.latestPosition()).isEqualTo(4L);
            assertThat(reader.behind(1L)).isEqualTo(3L);
            assertThat(reader.positionAt(Instant.now().plusSeconds(60))).isEqualTo(4L);

            // Forward after=1 limit=2 -> positions 2, 3 (more=true)
            var fwd = reader.readForward(1L, 2);
            assertThat(fwd.events()).extracting(FeedEvent::position).containsExactly(2L, 3L);
            assertThat(fwd.more()).isTrue();
            assertThat(fwd.last()).isEqualTo(4L);

            // Inclusive backward at=3 limit=2 -> positions 3, 2 (more=true)
            var bwd = reader.readBackward(3L, 2);
            assertThat(bwd.events()).extracting(FeedEvent::position).containsExactly(3L, 2L);
            assertThat(bwd.more()).isTrue();

            // limit=0 returns metadata only
            var meta = reader.readForward(0L, 0);
            assertThat(meta.events()).isEmpty();
            assertThat(meta.last()).isEqualTo(4L);

            // keepForever(): advancing clock 400 days and running keeper must delete NOTHING
            tester.advanceClock(Duration.ofDays(400));
            published.deleteOldEvents();
            assertThat(reader.trimmedPosition()).isZero();
            assertThat(reader.readForward(0L, 10).events()).hasSize(4);
            assertThat(feeds.isRunning()).isTrue();
        }
    }

    @Test
    void studioAuthAndOpsEndpointsWorkEndToEnd() {
        MemoryFeed<String> source = MemoryFeed.<String>of().append(List.of("ok", "poison", "after"));
        List<String> handled = new CopyOnWriteArrayList<>();

        FeedSpec<String> spec = FeedSpec.named("ops-feed")
            .from(source)
            .shadowOf("external-legacy")
            .dryRunRollback(false)
            .dedupBy(e -> e.value())
            .options(o -> o.poisonPolicy(PoisonPolicy.HALT))
            .forEach((entry, ctx) -> {
                if ("poison".equals(entry.value())) {
                    throw new IllegalStateException("bad");
                }
                ctx.afterCommit(() -> handled.add(entry.value()));
            });

        try (Feeds node = tester.node(b -> b.spec(spec))) {
            tester.read(node);
            assertThat(node.feed("ops-feed").status().partitions().getFirst().failing()).isTrue();

            TidemarkStudio studio = new TidemarkStudio(node);

            // Authenticated actor takes precedence over spoofed ?by= parameter
            TidemarkStudio.Response pauseResp = studio.handle(
                "POST", "/api/feeds/ops-feed/pause", Map.of("by", "spoofed", "reason", "maint"), "real-admin");
            assertThat(pauseResp.status()).isEqualTo(200);
            assertThat(node.feed("ops-feed").status().pausedBy()).isEqualTo("real-admin");

            assertThat(studio.handle("POST", "/api/feeds/ops-feed/resume", Map.of(), "real-admin").status()).isEqualTo(200);

            // skip-failing via Studio
            assertThat(studio.handle("POST", "/api/feeds/ops-feed/skip-failing", Map.of("count", "1"), "real-admin").status())
                .isEqualTo(200);
            tester.read(node);
            assertThat(handled).containsExactly("ok", "after");

            // clear-dedup via Studio
            assertThat(studio.handle("POST", "/api/feeds/ops-feed/clear-dedup", Map.of(), "real-admin").status()).isEqualTo(200);

            // external-baseline promote via Studio
            assertThat(studio.handle("POST", "/api/feeds/ops-feed/promote", Map.of(), "real-admin").status()).isEqualTo(200);

            // history and replays endpoints
            TidemarkStudio.Response history = studio.handle("GET", "/api/feeds/ops-feed/history", Map.of("limit", "10"));
            assertThat(history.status()).isEqualTo(200);
            String historyJson = new String(history.body(), StandardCharsets.UTF_8);
            assertThat(historyJson).contains("real-admin: maint").contains("real-admin: promoted over external-legacy")
                .contains("\"action\":\"PROMOTE_SHADOW\"");

            TidemarkStudio.Response replays = studio.handle("GET", "/api/feeds/ops-feed/replays", Map.of());
            assertThat(replays.status()).isEqualTo(200);
            assertThat(new String(replays.body(), StandardCharsets.UTF_8)).isEqualTo("[]");
        }
    }

    private List<String> readValues(String table) throws Exception {
        List<String> values = new ArrayList<>();
        try (Connection c = tester.dataSource().getConnection(); Statement s = c.createStatement();
             ResultSet rs = s.executeQuery("SELECT val FROM " + table + " ORDER BY val")) {
            while (rs.next()) {
                values.add(rs.getString(1));
            }
        }
        return values;
    }
}
