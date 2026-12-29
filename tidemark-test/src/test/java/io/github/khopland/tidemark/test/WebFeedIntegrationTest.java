package io.github.khopland.tidemark.test;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

import com.sun.net.httpserver.HttpServer;

import io.github.khopland.tidemark.FeedSpec;
import io.github.khopland.tidemark.Feeds;
import io.github.khopland.tidemark.web.ByteLog;
import io.github.khopland.tidemark.web.EntryDecoder;
import io.github.khopland.tidemark.web.Framing;
import io.github.khopland.tidemark.web.LogSource;
import io.github.khopland.tidemark.web.WebFeedSource;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.api.io.TempDir;

import static org.assertj.core.api.Assertions.assertThat;

final class WebFeedIntegrationTest {

    private HttpServer server;
    private URI baseUri;

    @TempDir
    Path tempDir;

    @BeforeEach
    void startServer() throws IOException {
        server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/releases.atom", exchange -> {
            byte[] body = """
                <?xml version="1.0" encoding="utf-8"?>
                <feed xmlns="http://www.w3.org/2005/Atom">
                  <title>Releases</title>
                  <entry>
                    <id>rel-2</id>
                    <title>v2.0</title>
                    <updated>2026-12-02T10:00:00Z</updated>
                  </entry>
                  <entry>
                    <id>rel-1</id>
                    <title>v1.0</title>
                    <updated>2026-12-01T10:00:00Z</updated>
                  </entry>
                </feed>
                """.getBytes(StandardCharsets.UTF_8);
            exchange.getResponseHeaders().set("Content-Type", "application/atom+xml; charset=utf-8");
            exchange.sendResponseHeaders(200, body.length);
            exchange.getResponseBody().write(body);
            exchange.close();
        });
        server.createContext("/news.rss", exchange -> {
            byte[] body = """
                <?xml version="1.0" encoding="utf-8"?>
                <rss version="2.0">
                  <channel>
                    <title>News</title>
                    <item>
                      <guid>news-1</guid>
                      <title>First</title>
                      <pubDate>Tue, 01 Dec 2026 10:00:00 GMT</pubDate>
                    </item>
                    <item>
                      <guid>news-2</guid>
                      <title>Second</title>
                      <pubDate>Wed, 02 Dec 2026 10:00:00 GMT</pubDate>
                    </item>
                  </channel>
                </rss>
                """.getBytes(StandardCharsets.UTF_8);
            exchange.getResponseHeaders().set("Content-Type", "application/rss+xml; charset=utf-8");
            exchange.sendResponseHeaders(200, body.length);
            exchange.getResponseBody().write(body);
            exchange.close();
        });
        server.createContext("/feed.json", exchange -> {
            byte[] body = """
                {
                  "version": "https://jsonfeed.org/version/1.1",
                  "title": "Events",
                  "items": [
                    {"id": "j-2", "title": "Two", "date_published": "2026-12-02T12:00:00Z"},
                    {"id": "j-1", "title": "One", "date_published": "2026-12-01T12:00:00Z"}
                  ]
                }
                """.getBytes(StandardCharsets.UTF_8);
            exchange.getResponseHeaders().set("Content-Type", "application/feed+json; charset=utf-8");
            exchange.sendResponseHeaders(200, body.length);
            exchange.getResponseBody().write(body);
            exchange.close();
        });
        server.start();
        baseUri = URI.create("http://127.0.0.1:" + server.getAddress().getPort());
    }

    @AfterEach
    void stopServer() {
        if (server != null) {
            server.stop(0);
        }
    }

    @RegisterExtension
    final FeedTester tester = FeedTester.of();

    @Test
    void readsAtomRssJsonFeedJsonSeqAndNdjsonEndToEnd() throws Exception {
        Path jsonSeqFile = tempDir.resolve("audit.json-seq");
        Files.writeString(jsonSeqFile, "\u001e{\"n\":1}\n\u001e{\"n\":2}\n", StandardCharsets.UTF_8);

        Path ndjsonFile = tempDir.resolve("events.ndjson");
        Files.writeString(ndjsonFile, "{\"k\":\"a\"}\n{\"k\":\"b\"}\n", StandardCharsets.UTF_8);

        List<String> atomSeen = new CopyOnWriteArrayList<>();
        List<String> rssSeen = new CopyOnWriteArrayList<>();
        List<String> jsonSeen = new CopyOnWriteArrayList<>();
        List<String> seqSeen = new CopyOnWriteArrayList<>();
        List<String> ndjsonSeen = new CopyOnWriteArrayList<>();

        try (Feeds feeds = tester.node(b -> b
                .spec(FeedSpec.named("atom")
                    .from(WebFeedSource.of(baseUri.resolve("/releases.atom").toString()))
                    .options(o -> o.pollInterval(Duration.ofSeconds(30)))
                    .forEach((entry, _) -> atomSeen.add(entry.value().title())))
                .spec(FeedSpec.named("rss")
                    .from(WebFeedSource.of(baseUri.resolve("/news.rss").toString()))
                    .options(o -> o.pollInterval(Duration.ofSeconds(30)))
                    .forEach((entry, _) -> rssSeen.add(entry.value().title())))
                .spec(FeedSpec.named("jsonfeed")
                    .from(WebFeedSource.of(baseUri.resolve("/feed.json").toString()))
                    .options(o -> o.pollInterval(Duration.ofSeconds(30)))
                    .forEach((entry, _) -> jsonSeen.add(entry.value().title())))
                .spec(FeedSpec.named("jsonseq")
                    .from(LogSource.of(ByteLog.file(jsonSeqFile), Framing.JSON_SEQ, EntryDecoder.text()))
                    .options(o -> o.pollInterval(Duration.ofSeconds(30)))
                    .forEach((entry, _) -> seqSeen.add(entry.value().value())))
                .spec(FeedSpec.named("ndjson")
                    .from(LogSource.of(ByteLog.file(ndjsonFile), Framing.LINES, EntryDecoder.text()))
                    .options(o -> o.pollInterval(Duration.ofSeconds(30)))
                    .forEach((entry, _) -> ndjsonSeen.add(entry.value().value()))))) {
            tester.read(feeds);
            assertThat(atomSeen).containsExactly("v1.0", "v2.0");
            assertThat(rssSeen).containsExactly("First", "Second");
            assertThat(jsonSeen).containsExactly("One", "Two");
            assertThat(seqSeen).containsExactly("{\"n\":1}", "{\"n\":2}");
            assertThat(ndjsonSeen).containsExactly("{\"k\":\"a\"}", "{\"k\":\"b\"}");
        }
    }
}
