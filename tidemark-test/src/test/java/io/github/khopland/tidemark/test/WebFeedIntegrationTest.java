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

import io.github.khopland.tidemark.FeedContext;
import io.github.khopland.tidemark.FeedHandler;
import io.github.khopland.tidemark.FeedName;
import io.github.khopland.tidemark.FeedOptions;
import io.github.khopland.tidemark.Feeds;
import io.github.khopland.tidemark.source.FeedSource;
import io.github.khopland.tidemark.web.ByteLog;
import io.github.khopland.tidemark.web.EntryDecoder;
import io.github.khopland.tidemark.web.FeedItem;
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
                .handler(new AtomFeed(baseUri.resolve("/releases.atom"), atomSeen))
                .handler(new RssFeed(baseUri.resolve("/news.rss"), rssSeen))
                .handler(new JsonFeed(baseUri.resolve("/feed.json"), jsonSeen))
                .handler(new JsonSeqFeed(jsonSeqFile, seqSeen))
                .handler(new NdjsonFeed(ndjsonFile, ndjsonSeen)))) {
            tester.read(feeds);
            assertThat(atomSeen).containsExactly("v1.0", "v2.0");
            assertThat(rssSeen).containsExactly("First", "Second");
            assertThat(jsonSeen).containsExactly("One", "Two");
            assertThat(seqSeen).containsExactly("{\"n\":1}", "{\"n\":2}");
            assertThat(ndjsonSeen).containsExactly("{\"k\":\"a\"}", "{\"k\":\"b\"}");
        }
    }

    // -------------------------------------------------------------------------
    // Feed handlers
    // -------------------------------------------------------------------------

    @FeedName("atom")
    private static final class AtomFeed implements FeedHandler<FeedItem> {
        private final URI uri;
        private final List<String> seen;

        AtomFeed(URI uri, List<String> seen) {
            this.uri = uri;
            this.seen = seen;
        }

        @Override
        public FeedSource source() {
            return WebFeedSource.of(uri.toString());
        }

        @Override
        public void configure(FeedOptions.Builder options) {
            options.pollInterval(Duration.ofSeconds(30));
        }

        @Override
        public void onEntry(FeedItem item, FeedContext ctx) {
            seen.add(item.title());
        }
    }

    @FeedName("rss")
    private static final class RssFeed implements FeedHandler<FeedItem> {
        private final URI uri;
        private final List<String> seen;

        RssFeed(URI uri, List<String> seen) {
            this.uri = uri;
            this.seen = seen;
        }

        @Override
        public FeedSource source() {
            return WebFeedSource.of(uri.toString());
        }

        @Override
        public void configure(FeedOptions.Builder options) {
            options.pollInterval(Duration.ofSeconds(30));
        }

        @Override
        public void onEntry(FeedItem item, FeedContext ctx) {
            seen.add(item.title());
        }
    }

    @FeedName("jsonfeed")
    private static final class JsonFeed implements FeedHandler<FeedItem> {
        private final URI uri;
        private final List<String> seen;

        JsonFeed(URI uri, List<String> seen) {
            this.uri = uri;
            this.seen = seen;
        }

        @Override
        public FeedSource source() {
            return WebFeedSource.of(uri.toString());
        }

        @Override
        public void configure(FeedOptions.Builder options) {
            options.pollInterval(Duration.ofSeconds(30));
        }

        @Override
        public void onEntry(FeedItem item, FeedContext ctx) {
            seen.add(item.title());
        }
    }

    @FeedName("jsonseq")
    private static final class JsonSeqFeed implements FeedHandler<LogSource.Entry<String>> {
        private final Path file;
        private final List<String> seen;

        JsonSeqFeed(Path file, List<String> seen) {
            this.file = file;
            this.seen = seen;
        }

        @Override
        public FeedSource source() {
            return LogSource.of(ByteLog.file(file), Framing.JSON_SEQ, EntryDecoder.text());
        }

        @Override
        public void configure(FeedOptions.Builder options) {
            options.pollInterval(Duration.ofSeconds(30));
        }

        @Override
        public void onEntry(LogSource.Entry<String> framed, FeedContext ctx) {
            seen.add(framed.value());
        }
    }

    @FeedName("ndjson")
    private static final class NdjsonFeed implements FeedHandler<LogSource.Entry<String>> {
        private final Path file;
        private final List<String> seen;

        NdjsonFeed(Path file, List<String> seen) {
            this.file = file;
            this.seen = seen;
        }

        @Override
        public FeedSource source() {
            return LogSource.of(ByteLog.file(file), Framing.LINES, EntryDecoder.text());
        }

        @Override
        public void configure(FeedOptions.Builder options) {
            options.pollInterval(Duration.ofSeconds(30));
        }

        @Override
        public void onEntry(LogSource.Entry<String> framed, FeedContext ctx) {
            seen.add(framed.value());
        }
    }
}
