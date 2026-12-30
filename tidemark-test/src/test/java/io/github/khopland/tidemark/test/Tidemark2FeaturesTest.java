package io.github.khopland.tidemark.test;

import java.net.SocketTimeoutException;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.Statement;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import io.github.khopland.tidemark.Entry;
import io.github.khopland.tidemark.ErrorClassifier;
import io.github.khopland.tidemark.FeedSpec;
import io.github.khopland.tidemark.Feeds;
import io.github.khopland.tidemark.Outcome;
import io.github.khopland.tidemark.PoisonPolicy;
import io.github.khopland.tidemark.ShadowComparator;
import io.github.khopland.tidemark.ShadowDiff;
import io.github.khopland.tidemark.StartAt;
import io.github.khopland.tidemark.TransactionalSink;
import io.github.khopland.tidemark.WakeMode;
import io.github.khopland.tidemark.publish.FeedPublication;
import io.github.khopland.tidemark.publish.FeedResponse;
import io.github.khopland.tidemark.publish.PublishedFeed;
import io.github.khopland.tidemark.publish.PublishedFeeds;
import io.github.khopland.tidemark.publish.UpcasterRegistry;
import io.github.khopland.tidemark.studio.TidemarkStudio;
import io.github.khopland.tidemark.web.CloudEventsFormat;
import io.github.khopland.tidemark.web.WebhookIngress;
import io.github.khopland.tidemark.web.WebhookSink;

import com.sun.net.httpserver.HttpServer;
import java.net.InetSocketAddress;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import static org.assertj.core.api.Assertions.assertThat;

/** End-to-end tests for Tidemark 2.0 capabilities on embedded Postgres. */
final class Tidemark2FeaturesTest {

    interface OrderEvents extends PublishedFeed<String> {}
    interface RawWebhooks extends PublishedFeed<byte[]> {}

    @RegisterExtension
    final FeedTester tester = FeedTester.of(_ -> {});

    @Test
    void coalesceByAndEntryMetadataAndSqlHelperWorkTogether() throws Exception {
        try (Connection c = tester.dataSource().getConnection(); Statement s = c.createStatement()) {
            s.execute("CREATE TABLE items (id text PRIMARY KEY, val text, cur text)");
        }
        MemoryFeed<String> source = MemoryFeed.<String>of().append(List.of("a:1", "b:1", "a:2", "a:3", "b:2"));
        AtomicInteger calls = new AtomicInteger();
        Feeds node = tester.node(b -> b.spec(FeedSpec.named("coalesced")
            .from(source)
            .coalesceBy(e -> e.value().split(":", 2)[0], (_, newer) -> newer)
            .onEntry((entry, ctx) -> {
                calls.incrementAndGet();
                String[] parts = entry.value().split(":", 2);
                ctx.update("INSERT INTO items (id, val, cur) VALUES (?, ?, ?) ON CONFLICT (id) DO UPDATE SET val = EXCLUDED.val, cur = EXCLUDED.cur",
                    parts[0], parts[1], entry.cursor());
                return Outcome.ok();
            })));
        tester.read(node);
        assertThat(calls.get()).isEqualTo(2);
        try (Connection c = tester.dataSource().getConnection(); Statement s = c.createStatement();
             ResultSet rs = s.executeQuery("SELECT id, val FROM items ORDER BY id")) {
            List<String> rows = new ArrayList<>();
            while (rs.next()) {
                rows.add(rs.getString(1) + "=" + rs.getString(2));
            }
            assertThat(rows).containsExactly("a=3", "b=2");
        }
    }

    @Test
    void keyShardedMapAsyncRunsConcurrentlyWhilePreservingPerKeyOrder() {
        MemoryFeed<String> source = MemoryFeed.<String>of().append(List.of("k1:1", "k2:1", "k1:2", "k2:2", "k1:3", "k2:3"));
        Map<String, List<String>> seenPerKey = new ConcurrentHashMap<>();
        Feeds node = tester.node(b -> b.spec(FeedSpec.named("sharded")
            .from(source)
            .keyBy(e -> e.value().split(":", 2)[0])
            .parallelLanes(4)
            .mapAsync(4, e -> e.value().toUpperCase())
            .forEach((entry, _) -> {
                String key = entry.value().split(":", 2)[0];
                seenPerKey.computeIfAbsent(key, _ -> new CopyOnWriteArrayList<>()).add(entry.value());
            })));
        tester.read(node);
        assertThat(seenPerKey.get("K1")).containsExactly("K1:1", "K1:2", "K1:3");
        assertThat(seenPerKey.get("K2")).containsExactly("K2:1", "K2:2", "K2:3");
    }

    @Test
    void sealedOutcomesAndErrorClassifierControlRetriesDeadLettersAndPauses() {
        MemoryFeed<String> source = MemoryFeed.<String>of().append(List.of("ok", "skip", "dlq", "transient"));
        AtomicInteger transientAttempts = new AtomicInteger();
        List<String> processed = new CopyOnWriteArrayList<>();

        Feeds node = tester.node(b -> b.spec(FeedSpec.named("outcomes")
            .from(source)
            .options(o -> o.poisonPolicy(PoisonPolicy.DEAD_LETTER))
            .classifyErrors(ErrorClassifier.defaults())
            .onEntry((entry, ctx) -> switch (entry.value()) {
                case "skip" -> Outcome.skip();
                case "dlq" -> Outcome.deadLetter("explicitly rejected");
                case "transient" -> {
                    if (transientAttempts.incrementAndGet() == 1) {
                        throw new SocketTimeoutException("upstream timeout");
                    }
                    ctx.afterCommit(() -> processed.add("transient"));
                    yield Outcome.ok();
                }
                default -> {
                    String v = entry.value();
                    ctx.afterCommit(() -> processed.add(v));
                    yield Outcome.ok();
                }
            })));

        // First read fails transiently on "transient" — must NOT dead-letter it!
        tester.read(node);
        assertThat(node.feed("outcomes").deadLetters(10)).isEmpty();
        assertThat(transientAttempts.get()).isEqualTo(1);

        // Advance past backoff and read again: "ok" + "transient" succeed, "skip" is skipped, "dlq" is dead-lettered
        tester.advanceClock(Duration.ofSeconds(10));
        tester.read(node);
        assertThat(processed).containsExactly("ok", "transient");
        assertThat(node.feed("outcomes").deadLetters(10)).hasSize(1);
    }

    @Test
    void transactionalSinkAndUpcastersWorkAtomically() throws Exception {
        try (Connection c = tester.dataSource().getConnection(); Statement s = c.createStatement()) {
            s.execute("CREATE TABLE projected (k text PRIMARY KEY, v text)");
        }
        UpcasterRegistry upcasters = UpcasterRegistry.builder()
            .registerText("order.paid", 1, s -> s.replace("v1:", "v2:"))
            .registerText("order.paid", 2, s -> s.replace("v2:", "v3:"))
            .build();

        PublishedFeeds published = PublishedFeeds.builder(tester.dataSource())
            .upcasters(upcasters)
            .publish(FeedPublication.of(OrderEvents.class)
                .to("db", TransactionalSink.of((events, ctx) -> {
                    for (var e : events) {
                        ctx.update("INSERT INTO projected (k, v) VALUES (?, ?)", e.key(), e.value());
                    }
                }))
                .serve("/ce/orders", CloudEventsFormat.of("urn:tidemark:test")))
            .build();

        Feeds node = tester.node(b -> b.extension(published));

        OrderEvents publisher = published.publisher(OrderEvents.class);
        publisher.withHeaders(Map.of(UpcasterRegistry.TYPE_HEADER, "order.paid", UpcasterRegistry.VERSION_HEADER, "1"))
            .append("ord-1", "v1:100");
        tester.read(node);

        try (Connection c = tester.dataSource().getConnection(); Statement s = c.createStatement();
             ResultSet rs = s.executeQuery("SELECT k, v FROM projected")) {
            assertThat(rs.next()).isTrue();
            assertThat(rs.getString(1)).isEqualTo("ord-1");
            assertThat(rs.getString(2)).isEqualTo("v3:100");
        }

        FeedResponse ce = published.serve("/ce/orders", URI.create("https://example.com/ce/orders"), null).orElseThrow();
        String body = new String(ce.body(), StandardCharsets.UTF_8);
        assertThat(ce.contentType()).contains("cloudevents-batch+json");
        assertThat(body).contains("\"specversion\":\"1.0\"").contains("\"type\":\"order.paid\"").contains("v3:100");
    }

    @Test
    void clusterRateLimitShadowDiffsAndStudioWorkEndToEnd() {
        MemoryFeed<String> srcA = MemoryFeed.<String>of().append(List.of("1", "2", "3"));
        MemoryFeed<String> srcB = MemoryFeed.<String>of().append(List.of("1", "2", "3"));
        Feeds node = tester.node(b -> b
            .spec(FeedSpec.named("orders-v1").from(srcA)
                .clusterRateLimit(1, Duration.ofSeconds(10))
                .pageSize(1)
                .forEach((_, _) -> {}))
            .spec(FeedSpec.named("orders-v2").from(srcB)
                .upstream("orders-v1")
                .startPaused(true)
                .forEach((_, _) -> {})));

        // Only 1 permit per 10s -> reads 1 page then releases cleanly with 0 failures
        tester.read(node);
        assertThat(node.feed("orders-v1").status().partitions().getFirst().itemsIngested()).isEqualTo(1);
        assertThat(node.feed("orders-v1").status().partitions().getFirst().failures()).isZero();

        // Shadow diff + Studio API (overview, peek, seek) + Promote
        node.recordShadowDiff("orders-v2", "orders-v1", "0", "1", "hashA", "hashB", "mismatch");
        List<ShadowDiff> diffs = node.shadowDiffs("orders-v2", 10);
        assertThat(diffs).hasSize(1);
        assertThat(diffs.getFirst().baselineHash()).isEqualTo("hashA");

        TidemarkStudio studio = new TidemarkStudio(node);
        assertThat(studio.handle("GET", "/", Map.of()).status()).isEqualTo(200);
        String overview = new String(studio.handle("GET", "/api/overview", Map.of()).body(), StandardCharsets.UTF_8);
        assertThat(overview).contains("\"orders-v1\"").contains("\"orders-v2\"");
        String peek = new String(studio.handle("GET", "/api/feeds/orders-v1/peek", Map.of("limit", "2")).body(), StandardCharsets.UTF_8);
        assertThat(peek).contains("\"entries\":[\"2\",\"3\"]");
        assertThat(studio.handle("POST", "/api/feeds/orders-v1/seek", Map.of("position", "BEGINNING")).status()).isEqualTo(200);

        node.promoteShadow("orders-v2", "orders-v1", "tester");
        assertThat(node.feed("orders-v1").status().paused()).isTrue();
        assertThat(node.feed("orders-v2").status().paused()).isFalse();
    }

    @Test
    void webhookSinkAndWebhookIngressVerifyHmacSha256() throws Exception {
        String secret = "super-secret-key";
        List<byte[]> received = new CopyOnWriteArrayList<>();
        PublishedFeeds receiverPublished = PublishedFeeds.builder(tester.dataSource())
            .publish(FeedPublication.of(RawWebhooks.class))
            .build();
        tester.node(b -> b
            .extension(receiverPublished)
            .spec(FeedSpec.named("noop").from(MemoryFeed.<String>of()).forEach((_, _) -> {})));
        WebhookIngress ingress = WebhookIngress.of(receiverPublished.publisher(RawWebhooks.class), secret);

        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/hook", exchange -> {
            byte[] body = exchange.getRequestBody().readAllBytes();
            Map<String, String> headers = new java.util.HashMap<>();
            exchange.getRequestHeaders().forEach((k, v) -> {
                if (!v.isEmpty()) headers.put(k, v.getFirst());
            });
            WebhookIngress.Result result = ingress.accept(headers, body);
            if (result.accepted()) {
                received.add(body);
            }
            exchange.sendResponseHeaders(result.status(), -1);
            exchange.close();
        });
        server.start();
        try {
            String url = "http://127.0.0.1:" + server.getAddress().getPort() + "/hook";
            PublishedFeeds senderPublished = PublishedFeeds.builder(tester.dataSource())
                .publish(FeedPublication.of(OrderEvents.class).to("wh", WebhookSink.<String>of(url).hmacSha256(secret)))
                .build();
            Feeds sender = tester.node(b -> b
                .schema("hook_sender")
                .extension(senderPublished));
            senderPublished.publisher(OrderEvents.class).append("k1", "{\"hello\":\"world\"}");
            tester.read(sender);
            assertThat(received).hasSize(1);
            assertThat(new String(received.getFirst(), StandardCharsets.UTF_8)).isEqualTo("{\"hello\":\"world\"}");
            assertThat(ingress.accept(Map.of("webhook-id", "x", "webhook-timestamp",
                Long.toString(Instant.now().getEpochSecond()), "webhook-signature", "v1,bad"), "hi".getBytes(StandardCharsets.UTF_8))
                .status()).isEqualTo(401);
        } finally {
            server.stop(0);
        }
    }

    @Test
    void autoListenWakesAnotherNodeQuickly() throws Exception {
        CountDownLatch delivered = new CountDownLatch(1);
        PublishedFeeds readerPublished = PublishedFeeds.builder(tester.dataSource())
            .publish(FeedPublication.of(OrderEvents.class).to("sink", events -> {
                if (!events.isEmpty()) delivered.countDown();
            }))
            .build();
        Feeds reader = tester.node(b -> b
            .schema("listen_test")
            .readInBackground(true)
            .wakeMode(WakeMode.AUTO_LISTEN)
            .extension(readerPublished));
        PublishedFeeds writerPublished = PublishedFeeds.builder(tester.dataSource())
            .publish(FeedPublication.of(OrderEvents.class).to("sink", _ -> {}))
            .build();
        tester.node(b -> b
            .schema("listen_test")
            .readInBackground(false)
            .wakeMode(WakeMode.AUTO_LISTEN)
            .extension(writerPublished));

        // Give listener a moment to attach, then append from writer
        Thread.sleep(100);
        writerPublished.publisher(OrderEvents.class).append("fast", "ping");
        assertThat(delivered.await(5, TimeUnit.SECONDS)).isTrue();
        assertThat(reader.isRunning()).isTrue();
    }

    @Test
    void localMultiConsumerTopicsReadPublishedFeedIndependentlyWithDagLineage() {
        List<String> searchSeen = new CopyOnWriteArrayList<>();
        List<String> liveSeen = new CopyOnWriteArrayList<>();

        PublishedFeeds writerPublished = PublishedFeeds.builder(tester.dataSource())
            .publish(FeedPublication.of(OrderEvents.class))
            .build();
        tester.node(b -> b
            .schema("local_topics")
            .extension(writerPublished));
        writerPublished.publisher(OrderEvents.class).append("o1", "first");

        PublishedFeeds consumerPublished = PublishedFeeds.builder(tester.dataSource()).build();
        // Register consumers BEFORE publication to verify order-independent binding
        FeedSpec<io.github.khopland.tidemark.FeedEvent<String>> searchSpec = consumerPublished
            .fromPublished("search-indexer", OrderEvents.class, StartAt.OLDEST)
            .forEach((entry, _) -> searchSeen.add(entry.value().key() + "=" + entry.value().value()));
        FeedSpec<io.github.khopland.tidemark.FeedEvent<String>> liveSpec = consumerPublished
            .fromPublished("live-analytics", OrderEvents.class, StartAt.LATEST)
            .forEach((entry, _) -> liveSeen.add(entry.value().key() + "=" + entry.value().value()));
        consumerPublished.register(FeedPublication.of(OrderEvents.class));

        Feeds consumers = tester.node(b -> b
            .schema("local_topics")
            .spec(searchSpec)
            .spec(liveSpec)
            .extension(consumerPublished));

        // search-indexer reads o1 from OLDEST; live-analytics started at LATEST so it skips o1
        tester.read(consumers);
        assertThat(searchSeen).containsExactly("o1=first");
        assertThat(liveSeen).isEmpty();

        writerPublished.publisher(OrderEvents.class).append("o2", "second");
        consumers.pollNow();
        tester.read(consumers);

        assertThat(searchSeen).containsExactly("o1=first", "o2=second");
        assertThat(liveSeen).containsExactly("o2=second");

        TidemarkStudio studio = new TidemarkStudio(consumers);
        String overview = new String(studio.handle("GET", "/api/overview", Map.of()).body(), StandardCharsets.UTF_8);
        assertThat(overview).contains("\"upstreams\":[\"order-events\"]");
    }

    @Test
    void automatedShadowFeedRollsBackDryRunSqlRecordsDiffsAndPromotesViaStudio() throws Exception {
        try (Connection c = tester.dataSource().getConnection(); Statement s = c.createStatement()) {
            s.execute("CREATE TABLE shadow_target (val text PRIMARY KEY)");
        }
        MemoryFeed<String> source = MemoryFeed.<String>of().append(List.of("ok-1", "diff-2", "ok-3"));
        Feeds node = tester.node(b -> b
            .schema("auto_shadow")
            .spec(FeedSpec.named("orders-v1")
                .from(MemoryFeed.<String>of())
                .forEach((_, _) -> {}))
            .spec(FeedSpec.named("orders-v2")
                .from(source)
                .shadowOf("orders-v1", ShadowComparator.comparing(
                    e -> e.value(),
                    e -> e.value().equals("diff-2") ? "changed-2" : e.value()))
                .dryRunRollback(true)
                .forEach((entry, ctx) -> ctx.update("INSERT INTO shadow_target (val) VALUES (?)", entry.value()))));

        tester.read(node);

        // Dry-run rollback kept shadow_target completely untouched while shadow cursor & counter advanced
        try (Connection c = tester.dataSource().getConnection(); Statement s = c.createStatement();
             ResultSet rs = s.executeQuery("SELECT count(*) FROM shadow_target")) {
            assertThat(rs.next()).isTrue();
            assertThat(rs.getLong(1)).isZero();
        }
        assertThat(node.feed("orders-v2").status().partitions().getFirst().itemsIngested()).isEqualTo(3);

        List<ShadowDiff> diffs = node.shadowDiffs("orders-v2", 10);
        assertThat(diffs).hasSize(1);
        assertThat(diffs.getFirst().baselineHash()).isEqualTo("diff-2");
        assertThat(diffs.getFirst().shadowHash()).isEqualTo("changed-2");

        // Studio exposes shadow metadata + 1-click promote endpoint
        TidemarkStudio studio = new TidemarkStudio(node);
        String overview = new String(studio.handle("GET", "/api/overview", Map.of()).body(), StandardCharsets.UTF_8);
        assertThat(overview).contains("\"shadowOf\":\"orders-v1\"").contains("\"shadowDiffs\":1");
        assertThat(studio.handle("POST", "/api/feeds/orders-v2/promote", Map.of()).status()).isEqualTo(200);
        assertThat(node.feed("orders-v1").status().paused()).isTrue();

        // After promotion, dryRunRollback is disabled and subsequent entries commit to shadow_target
        source.append("live-4");
        node.feed("orders-v2").pollNow();
        tester.read(node);
        try (Connection c = tester.dataSource().getConnection(); Statement s = c.createStatement();
             ResultSet rs = s.executeQuery("SELECT val FROM shadow_target")) {
            assertThat(rs.next()).isTrue();
            assertThat(rs.getString(1)).isEqualTo("live-4");
        }
    }
}
