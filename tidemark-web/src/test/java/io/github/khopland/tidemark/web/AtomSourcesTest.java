package io.github.khopland.tidemark.web;

import java.io.IOException;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;

import io.github.khopland.tidemark.source.Bounded;
import io.github.khopland.tidemark.source.CursorCodec;
import io.github.khopland.tidemark.source.FeedSource;
import io.github.khopland.tidemark.source.Lag;
import io.github.khopland.tidemark.source.Page;
import io.github.khopland.tidemark.source.ReverseCursorSource;
import io.github.khopland.tidemark.source.SeeksToLatest;
import io.github.khopland.tidemark.source.Splittable;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/** Tests for Atom categories, inline XML content, AtomArchiveSource linkRels/Bounded/404, AtomHopperSource, AtomOffsetSource, FeedHttp, and HttpApiSource.builder. */
final class AtomSourcesTest {

    private static final String P = FeedSource.SINGLE;

    private StubServer server;

    @BeforeEach
    void start() throws IOException {
        server = new StubServer();
    }

    @AfterEach
    void stop() {
        server.close();
    }

    @Test
    void xmlFeedsParsesCategoriesAndPreservesInlineXmlContent() throws Exception {
        String atom = """
            <?xml version="1.0" encoding="UTF-8"?>
            <feed xmlns="http://www.w3.org/2005/Atom">
              <id>urn:test:feed</id>
              <link rel="previous" href="/page/1"/>
              <link rel="next" href="/page/3"/>
              <entry>
                <id>urn:uuid:1</id>
                <title>Entry 1</title>
                <updated>2026-01-01T10:00:00Z</updated>
                <category term="ORDER_PAID" scheme="urn:example:type" label="Order Paid"/>
                <category term="V2"/>
                <content type="application/xml"><ns:event xmlns:ns="urn:test" id="42"><ns:status>OK</ns:status></ns:event></content>
              </entry>
            </feed>
            """;

        FeedDocument doc = XmlFeeds.parse(atom.getBytes(StandardCharsets.UTF_8),
            URI.create("https://example.test/page/2"), "previous", "next");
        assertThat(doc.older()).isEqualTo(URI.create("https://example.test/page/1"));
        assertThat(doc.newer()).isEqualTo(URI.create("https://example.test/page/3"));
        assertThat(doc.links()).containsKeys("previous", "next");
        assertThat(doc.items()).singleElement().satisfies(item -> {
            assertThat(item.categories()).containsExactly(
                new FeedItem.Category("ORDER_PAID", "urn:example:type", "Order Paid"),
                new FeedItem.Category("V2", null, null));
            assertThat(item.hasCategory("ORDER_PAID")).isTrue();
            assertThat(item.hasCategory("V2")).isTrue();
            assertThat(item.hasCategory("OTHER")).isFalse();
            assertThat(item.content())
                .contains("event")
                .contains("id=\"42\"")
                .contains("OK");
        });
    }

    @Test
    void atomArchiveSupportsBoundedLinkRelsAndNotFoundAsEmpty() throws Exception {
        String p1 = """
            <feed xmlns="http://www.w3.org/2005/Atom">
              <id>urn:aa</id>
              <link rel="next" href="/aa/p2"/>
              <entry><id>e2</id><title>2</title></entry>
              <entry><id>e1</id><title>1</title></entry>
            </feed>
            """;
        String p2 = """
            <feed xmlns="http://www.w3.org/2005/Atom">
              <id>urn:aa</id>
              <link rel="previous" href="/aa/p1"/>
              <entry><id>e4</id><title>4</title></entry>
              <entry><id>e3</id><title>3</title></entry>
            </feed>
            """;
        server.text("/aa/p1", "application/atom+xml", p1)
            .text("/aa/p2", "application/atom+xml", p2);

        // Custom linkRels ("previous" = older, "next" = newer)
        try (AtomArchiveSource archive = AtomArchiveSource.of(server.uri("/aa/p2").toString())
                .linkRels("previous", "next")) {
            assertThat(archive.supports(Bounded.class)).isTrue();
            Page<FeedItem, ArchiveCursor> first = archive.read(P, archive.beginning(P), 2);
            assertThat(first.entries()).extracting(FeedItem::id).containsExactly("e1", "e2");
            assertThat(archive.after(P, first.entries().getLast())).isEqualTo(first.next());
            assertThat(archive.compare(P, archive.after(P, first.entries().getFirst()), first.next())).isNegative();

            Page<FeedItem, ArchiveCursor> second = archive.read(P, first.next(), 2);
            assertThat(second.entries()).extracting(FeedItem::id).containsExactly("e3", "e4");
            assertThat(archive.compare(P, first.next(), second.next())).isNegative();
        }

        // 404 treated as empty with notFoundAsEmpty()
        server.on("/missing", ex -> StubServer.send(ex, 404, "text/plain", "not found"));
        try (AtomArchiveSource missing = AtomArchiveSource.of(server.uri("/missing").toString()).notFoundAsEmpty()) {
            assertThat(missing.read(P, missing.beginning(P), 10).entries()).isEmpty();
            assertThat(missing.latest(P)).isEqualTo(missing.beginning(P));
        }
    }

    @Test
    void atomHopperReadsForwardBackwardLatestBoundedAnd404() throws Exception {
        List<String> items = List.of("m1", "m2", "m3", "m4", "m5");
        server.on("/hopper", ex -> {
            String q = ex.getRequestURI().getRawQuery();
            String marker = param(q, "marker");
            String dir = param(q, "direction");
            int limit = Integer.parseInt(param(q, "limit"));
            List<String> slice;
            boolean older = false;
            boolean newer = false;
            if ("forward".equals(dir)) {
                int start = (marker == null ? -1 : items.indexOf(marker)) + 1;
                int end = Math.min(items.size(), start + limit);
                slice = start < items.size() ? items.subList(start, end).reversed() : List.of();
                newer = end < items.size();
            } else {
                int end = marker == null ? items.size() : Math.max(0, items.indexOf(marker));
                int start = Math.max(0, end - limit);
                slice = items.subList(start, end).reversed();
                older = start > 0;
                newer = end < items.size();
            }
            String base = server.uri("/hopper").toString();
            StringBuilder xml = new StringBuilder("<feed xmlns=\"http://www.w3.org/2005/Atom\"><id>h</id>");
            if (marker == null && "backward".equals(dir)) {
                xml.append("<link rel=\"last\" href=\"").append(base).append("?marker=m3&amp;direction=backward&amp;limit=").append(limit).append("\"/>");
            }
            if (older && !slice.isEmpty()) {
                xml.append("<link rel=\"next\" href=\"").append(base).append("?marker=").append(slice.getLast()).append("&amp;direction=backward&amp;limit=").append(limit).append("\"/>");
            }
            if (newer && !slice.isEmpty()) {
                xml.append("<link rel=\"previous\" href=\"").append(base).append("?marker=").append(slice.getFirst()).append("&amp;direction=forward&amp;limit=").append(limit).append("\"/>");
            }
            for (String id : slice) {
                xml.append("<entry><id>").append(id).append("</id><title>").append(id).append("</title></entry>");
            }
            xml.append("</feed>");
            StubServer.send(ex, 200, "application/atom+xml", xml.toString());
        });

        try (AtomHopperSource hopper = AtomHopperSource.of(server.uri("/hopper").toString())) {
            assertThat(hopper.latest(P)).isEqualTo("m5");

            // Backward scan from latest (inclusive of m5, then exclusive pages down to m1)
            Page<FeedItem, String> b1 = hopper.readBackward(P, "m5", null, 2);
            assertThat(b1.entries()).extracting(FeedItem::id).containsExactly("m5", "m4");
            assertThat(b1.more()).isTrue();
            Page<FeedItem, String> b2 = hopper.readBackward(P, b1.next(), null, 2);
            assertThat(b2.entries()).extracting(FeedItem::id).containsExactly("m3", "m2");
            assertThat(b2.more()).isTrue();
            Page<FeedItem, String> b3 = hopper.readBackward(P, b2.next(), null, 2);
            assertThat(b3.entries()).extracting(FeedItem::id).containsExactly("m1");
            assertThat(b3.more()).isFalse();

            // Forward from beginning using <link rel="last">
            Page<FeedItem, String> f1 = hopper.read(P, "", 2);
            assertThat(f1.entries()).extracting(FeedItem::id).containsExactly("m1", "m2");
            Page<FeedItem, String> f2 = hopper.read(P, f1.next(), 2);
            assertThat(f2.entries()).extracting(FeedItem::id).containsExactly("m3", "m4");
            Page<FeedItem, String> f3 = hopper.read(P, f2.next(), 2);
            assertThat(f3.entries()).extracting(FeedItem::id).containsExactly("m5");
        }

        server.on("/hopper-404", ex -> StubServer.send(ex, 404, "text/plain", "gone"));
        try (AtomHopperSource missing = AtomHopperSource.of(server.uri("/hopper-404").toString()).notFoundAsEmpty()) {
            assertThat(missing.read(P, "", 5).entries()).isEmpty();
            assertThat(missing.latest(P)).isEmpty();
        }
    }

    @Test
    void atomOffsetLinkedAndNamedModesSupportForwardBackwardLatestLagSplitAnd404() throws Exception {
        // 1) Linked upper offset with alwaysReversed
        server.on("/linked", ex -> {
            String path = ex.getRequestURI().getPath();
            if (path.endsWith("/chronological/limit")) {
                StubServer.send(ex, 200, "text/plain", "5");
                return;
            }
            int size = Integer.parseInt(param(ex.getRequestURI().getRawQuery(), "size"));
            long off = Long.parseLong(path.substring(path.lastIndexOf('/') + 1));
            List<Long> all = List.of(1L, 2L, 3L, 4L, 5L);
            List<Long> slice;
            if (path.contains("/chronological/")) {
                // Simulate a server that returns newest-first even on forward pages (alwaysReversed)
                slice = all.stream().filter(x -> x >= off).limit(size).toList().reversed();
            } else {
                List<Long> upTo = all.stream().filter(x -> x <= off).toList();
                slice = upTo.subList(Math.max(0, upTo.size() - size), upTo.size()).reversed();
            }
            StubServer.send(ex, 200, "application/atom+xml", atomOf(slice, "urn:seq:"));
        });

        try (AtomOffsetSource linked = AtomOffsetSource.withLinkedUpperOffset(server.uri("/linked").toString())
                .offsetResolver(id -> Long.parseLong(id.substring("urn:seq:".length())))
                .alwaysReversed()) {
            assertThat(linked.latest(P)).isEqualTo(5L);
            assertThat(linked.behind(P, 2L)).isEqualTo(3L);
            assertThat(linked.split(P, 0L, 5L, 2)).containsExactly(
                new Splittable.Range<>(0L, 3L), new Splittable.Range<>(3L, 5L));

            Page<FeedItem, Long> fwd = linked.read(P, 0L, 3);
            assertThat(fwd.entries()).extracting(FeedItem::id).containsExactly("urn:seq:1", "urn:seq:2", "urn:seq:3");
            assertThat(fwd.next()).isEqualTo(3L);

            Page<FeedItem, Long> bwd = linked.readBackward(P, 5L, 2L, 2);
            assertThat(bwd.entries()).extracting(FeedItem::id).containsExactly("urn:seq:5", "urn:seq:4");
            assertThat(bwd.next()).isEqualTo(3L);
            assertThat(bwd.more()).isTrue();

            Page<FeedItem, Long> bwd2 = linked.readBackward(P, bwd.next(), 2L, 2);
            assertThat(bwd2.entries()).extracting(FeedItem::id).containsExactly("urn:seq:3");
            assertThat(bwd2.next()).isEqualTo(2L);
            assertThat(bwd2.more()).isFalse();
        }

        // 2) Named upper offset with inclusiveForward (server treats {offset}/newer/{count} as strictly > offset)
        server.on("/named", ex -> {
            String path = ex.getRequestURI().getPath();
            String[] parts = path.split("/");
            List<Long> all = List.of(1L, 2L, 3L, 4L);
            if ("latest".equals(parts[2])) {
                int count = Integer.parseInt(parts[3]);
                List<Long> slice = all.subList(Math.max(0, all.size() - count), all.size()).reversed();
                StubServer.send(ex, 200, "application/atom+xml", atomOf(slice, ""));
                return;
            }
            long off = Long.parseLong(parts[2]);
            String dir = parts[3];
            int count = Integer.parseInt(parts[4]);
            List<Long> slice = "newer".equals(dir)
                ? all.stream().filter(x -> x > off).limit(count).toList()
                : all.stream().filter(x -> x <= off).toList().reversed().stream().limit(count).toList();
            StubServer.send(ex, 200, "application/atom+xml", atomOf(slice, ""));
        });

        try (AtomOffsetSource named = AtomOffsetSource.withNamedUpperOffset(server.uri("/named").toString())
                .inclusiveForward()) {
            assertThat(named.latest(P)).isEqualTo(4L);
            Page<FeedItem, Long> f1 = named.read(P, 0L, 2);
            assertThat(f1.entries()).extracting(FeedItem::id).containsExactly("1", "2");
            Page<FeedItem, Long> f2 = named.read(P, f1.next(), 2);
            assertThat(f2.entries()).extracting(FeedItem::id).containsExactly("3", "4");
        }

        // 3) 404 returns empty
        server.on("/offset-404", ex -> StubServer.send(ex, 404, "text/plain", "missing"));
        try (AtomOffsetSource missing = AtomOffsetSource.withLinkedUpperOffset(server.uri("/offset-404").toString())
                .notFoundAsEmpty()) {
            assertThat(missing.latest(P)).isZero();
            assertThat(missing.read(P, 0L, 10).entries()).isEmpty();
        }
    }

    @Test
    void feedHttpAndHttpApiSourceBuilderSupportCapabilitiesAnd404() throws Exception {
        server.text("/ping", "text/plain", "pong")
            .on("/404", ex -> StubServer.send(ex, 404, "text/plain", "nope"))
            .on("/api", ex -> {
                String dir = param(ex.getRequestURI().getRawQuery(), "dir");
                if ("bwd".equals(dir)) {
                    StubServer.send(ex, 200, "application/json", "3,2");
                } else {
                    StubServer.send(ex, 200, "application/json", "1,2");
                }
            })
            .text("/api/latest", "text/plain", "5");

        try (FeedHttp http = FeedHttp.of(HttpOption.header("X-Test", "1"))) {
            FeedHttp.Answer ok = http.get(server.uri("/ping"), Map.of("Accept", "text/plain"));
            assertThat(http.bodyText(ok, 200)).isEqualTo("pong");
            FeedHttp.Answer missing = http.get(server.uri("/404"), Map.of());
            assertThat(missing.status()).isEqualTo(404);
            missing.body().close();
        }

        // Minimal builder without optional capabilities
        try (HttpApiSource<String, Long> minimal = HttpApiSource.<String, Long>builder(
                (_, _) -> server.uri("/api"), CursorCodec.number(), 0L,
                (body, _) -> Page.last(List.of(body.split(",")), 2L))
                .build()) {
            assertThat(minimal.supports(ReverseCursorSource.class)).isFalse();
            assertThat(minimal.supports(SeeksToLatest.class)).isFalse();
            assertThat(minimal.supports(Bounded.class)).isFalse();
            assertThat(minimal.supports(Lag.class)).isFalse();
            assertThat(minimal.read(P, 0L, 2).entries()).containsExactly("1", "2");
        }

        // Full builder with all optional capabilities + notFoundAsEmpty
        try (HttpApiSource<String, Long> rich = HttpApiSource.<String, Long>builder(
                (_, _) -> server.uri("/api?dir=fwd"), CursorCodec.number(), 0L,
                (body, _) -> Page.last(List.of(body.split(",")), 2L))
                .readBackward((http, _, _, _) -> {
                    String body = http.bodyText(http.get(server.uri("/api?dir=bwd"), Map.of()), 200);
                    return Page.last(List.of(body.split(",")), 1L);
                })
                .latest(http -> Long.parseLong(http.bodyText(http.get(server.uri("/api/latest"), Map.of()), 200).trim()))
                .after(Long::parseLong)
                .behind((http, cursor) -> {
                    long latest = Long.parseLong(http.bodyText(http.get(server.uri("/api/latest"), Map.of()), 200).trim());
                    return Math.max(0L, latest - cursor);
                })
                .accept("application/json")
                .notFoundAsEmpty()
                .build()) {
            assertThat(rich.supports(ReverseCursorSource.class)).isTrue();
            assertThat(rich.supports(SeeksToLatest.class)).isTrue();
            assertThat(rich.supports(Bounded.class)).isTrue();
            assertThat(rich.supports(Lag.class)).isTrue();
            assertThat(rich.latest(P)).isEqualTo(5L);
            assertThat(rich.behind(P, 2L)).isEqualTo(3L);
            assertThat(rich.readBackward(P, 3L, 1L, 2).entries()).containsExactly("3", "2");
            assertThat(rich.after(P, "4")).isEqualTo(4L);
        }

        try (HttpApiSource<String, Long> missing = HttpApiSource.<String, Long>builder(
                (_, _) -> server.uri("/404"), CursorCodec.number(), 0L,
                (body, _) -> Page.last(List.of(body), 1L))
                .notFoundAsEmpty()
                .build()) {
            assertThat(missing.read(P, 0L, 5).entries()).isEmpty();
        }
    }

    private static String atomOf(List<Long> ids, String prefix) {
        StringBuilder xml = new StringBuilder("<feed xmlns=\"http://www.w3.org/2005/Atom\"><id>urn:t</id>");
        for (Long id : ids) {
            xml.append("<entry><id>").append(prefix).append(id).append("</id><title>").append(id).append("</title></entry>");
        }
        return xml.append("</feed>").toString();
    }

    private static String param(String query, String key) {
        if (query == null) {
            return null;
        }
        for (String pair : query.split("&")) {
            int eq = pair.indexOf('=');
            if (eq > 0 && key.equals(pair.substring(0, eq))) {
                return pair.substring(eq + 1);
            }
        }
        return null;
    }
}
