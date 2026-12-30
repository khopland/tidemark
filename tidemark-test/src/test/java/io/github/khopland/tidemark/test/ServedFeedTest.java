package io.github.khopland.tidemark.test;

import java.net.InetSocketAddress;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.stream.IntStream;

import io.github.khopland.tidemark.FeedSink;
import io.github.khopland.tidemark.publish.FeedPublication;
import io.github.khopland.tidemark.publish.FeedResponse;
import io.github.khopland.tidemark.publish.PublishedFeed;
import io.github.khopland.tidemark.publish.PublishedFeeds;
import io.github.khopland.tidemark.source.Page;
import io.github.khopland.tidemark.web.AtomFormat;
import io.github.khopland.tidemark.web.FeedItem;
import io.github.khopland.tidemark.web.ItemCursor;
import io.github.khopland.tidemark.web.JsonFeedFormat;
import io.github.khopland.tidemark.web.PublishedEntry;
import io.github.khopland.tidemark.web.PublishedFeedSource;
import io.github.khopland.tidemark.web.SequenceJsonFormat;
import io.github.khopland.tidemark.web.WebFeedSource;

import com.sun.net.httpserver.HttpServer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import static org.assertj.core.api.Assertions.assertThat;

/** Published feeds served over HTTP and read back with the feed reader of this project, and sinks woken by appends. */
final class ServedFeedTest {

    interface Releases extends PublishedFeed<String> {}

    private final List<String> sunk = new CopyOnWriteArrayList<>();
    private final FeedSink<String> sink = events -> events.forEach(e -> sunk.add(e.value()));

    @RegisterExtension
    final FeedTester tester = FeedTester.of((feeds, ds) -> feeds
        .extension(PublishedFeeds.builder(ds)
            .publish(FeedPublication.of(Releases.class)
                .to("list", sink)
                .serve("/releases.atom", AtomFormat.of("Releases & more", (event, item) -> item
                    .title(event.value())
                    .link("https://example.com/r?a=1&b=" + event.position())
                    .summary("summary of " + event.value())))
                .serve("/releases.json", JsonFeedFormat.of("Releases", (event, item) -> item
                    .title(event.value())
                    .content("<b>" + event.value() + "</b>")))
                .serve("/bare.atom", AtomFormat.of("Bare", (_, item) -> item))
                .serve("/html.atom", AtomFormat.<String>of("Html", (event, item) -> item.content("<b>" + event.value() + "</b>"))
                    .withHtmlContent().withAuthor("Ann").withId("tag:example.com,2026:releases"))
                .serve("/releases", SequenceJsonFormat.of())
                .eventsPerDocument(3))
            .build())
        .overrideFeedOptions("releases-to-list", o -> o.pollInterval(Duration.ofHours(1))));
    private PublishedFeeds published;
    private Releases releases;

    private HttpServer server;
    private String base;

    @BeforeEach
    void serve() throws Exception {
        published = tester.feeds().extension(PublishedFeeds.class).orElseThrow();
        releases = published.publisher(Releases.class);
        server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        base = "http://127.0.0.1:" + server.getAddress().getPort();
        server.createContext("/", exchange -> {
            URI address = URI.create(base + exchange.getRequestURI());
            FeedResponse response = published.serve(
                address.getPath(), address, exchange.getRequestHeaders().getFirst("If-None-Match")).orElseThrow();
            exchange.getResponseHeaders().set("ETag", response.etag());
            exchange.getResponseHeaders().set("Content-Type", response.contentType());
            exchange.sendResponseHeaders(response.status(), response.body().length == 0 ? -1 : response.body().length);
            exchange.getResponseBody().write(response.body());
            exchange.close();
        });
        server.start();
    }

    @AfterEach
    void stop() {
        server.stop(0);
    }

    @Test
    void atomAndJsonFeedAreReadBackInOrderAcrossDocuments() throws Exception {
        List<String> titles = new ArrayList<>();
        for (int i = 1; i <= 8; i++) {
            titles.add("v" + i + " <&> \"quoted\" \uD83D\uDE80");
            releases.append(null, titles.getLast());
        }
        for (String path : List.of("/releases.atom", "/releases.json?token=a%20b")) {
            try (WebFeedSource reader = WebFeedSource.of(base + path)) {
                Page<FeedItem, ItemCursor> page = reader.read("0", ItemCursor.BEGINNING, 100);
                assertThat(page.entries()).as(path).extracting(FeedItem::title).containsExactlyElementsOf(titles);
                assertThat(page.entries()).allSatisfy(item -> assertThat(item.id()).startsWith("urn:uuid:"));

                releases.append(null, "next");
                assertThat(reader.read("0", page.next(), 100).entries()).extracting(FeedItem::title).containsExactly("next");
                titles.add("next");
            }
        }
        try (WebFeedSource reader = WebFeedSource.of(base + "/releases.atom")) {
            FeedItem first = reader.read("0", ItemCursor.BEGINNING, 1).entries().getFirst();
            assertThat(first.link()).isEqualTo("https://example.com/r?a=1&b=1");
            assertThat(first.summary()).startsWith("summary of v1");
        }
        try (WebFeedSource reader = WebFeedSource.of(base + "/releases.json")) {
            assertThat(reader.read("0", ItemCursor.BEGINNING, 1).entries().getFirst().content()).startsWith("<b>v1");
        }
        assertThat(get("/releases.json?token=a%20b", null).body()).contains("token=a%20b&before=");
    }

    @Test
    void aPageMayBeLargerThanWhatIsServedAtOnce() throws Exception {
        releases.appendAll(IntStream.rangeClosed(1, 1_001).mapToObj(i -> "v" + i).toList(), _ -> null);
        try (PublishedFeedSource<String> reader = PublishedFeedSource.of(base + "/releases", String.class)) {
            Page<PublishedEntry<String>, Long> first = reader.read("0", 0L, 5_000);
            assertThat(first.entries()).hasSize(1_000);
            assertThat(first.more()).isTrue();
            assertThat(reader.read("0", first.next(), 5_000).entries()).extracting(PublishedEntry::payload).containsExactly("v1001");
            assertThat(reader.readBackward("0", 1_001L, 5_000).entries()).hasSize(1_000);
        }
    }

    @Test
    void unchangedDocumentsAreNotSentAgain() throws Exception {
        HttpResponse<String> empty = get("/releases.atom", null);
        assertThat(empty.statusCode()).isEqualTo(200);
        assertThat(empty.body()).contains("<title>Releases &amp; more</title>").doesNotContain("<entry>");

        releases.append(null, "v1");
        HttpResponse<String> first = get("/releases.atom", null);
        String etag = first.headers().firstValue("ETag").orElseThrow();
        assertThat(first.headers().firstValue("Content-Type")).contains("application/atom+xml;charset=UTF-8");
        assertThat(etag).isNotEqualTo(empty.headers().firstValue("ETag").orElseThrow());
        assertThat(get("/releases.atom", "\"other\", W/" + etag).statusCode()).isEqualTo(304);

        releases.append(null, "v2");
        assertThat(get("/releases.atom", etag).statusCode()).isEqualTo(200);
        assertThat(get("/releases.atom?before=x", null).statusCode()).isEqualTo(400);
    }

    @Test
    void itemsStayReadableWithAwkwardTextAndLittleMapping() throws Exception {
        releases.append("key \u0001 1", "a \u0000 bell");
        String bare = get("/bare.atom", null).body();
        assertThat(bare).contains("<title>key \uFFFD 1</title>").contains("<content type=\"text\">key \uFFFD 1</content>");
        assertThat(get("/html.atom", null).body())
            .contains("<content type=\"html\">&lt;b&gt;a \uFFFD bell&lt;/b&gt;</content>")
            .contains("<name>Ann</name>").contains("<id>tag:example.com,2026:releases</id>");
        assertThat(get("/releases.json", null).body()).contains("\"content_text\"").doesNotContain("content_html");
        try (WebFeedSource reader = WebFeedSource.of(base + "/bare.atom")) {
            assertThat(reader.read("0", ItemCursor.BEGINNING, 10).entries()).hasSize(1);
        }
    }

    @Test
    void appendingWakesSinksBeforeTheirNextPoll() throws Exception {
        tester.read(); // the next poll is in an hour
        releases.append(null, "v1");
        long deadline = System.nanoTime() + Duration.ofSeconds(10).toNanos();
        while (sunk.isEmpty() && System.nanoTime() < deadline) {
            Thread.sleep(5);
            tester.read();
        }
        assertThat(sunk).containsExactly("v1");
    }

    private HttpResponse<String> get(String path, String ifNoneMatch) throws Exception {
        HttpRequest.Builder request = HttpRequest.newBuilder(URI.create(base + path));
        if (ifNoneMatch != null) {
            request.header("If-None-Match", ifNoneMatch);
        }
        try (HttpClient client = HttpClient.newHttpClient()) {
            return client.send(request.build(), HttpResponse.BodyHandlers.ofString());
        }
    }
}
