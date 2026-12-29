package io.github.khopland.tidemark.test;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.Statement;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

import com.sun.net.httpserver.HttpServer;

import io.github.khopland.tidemark.FeedSpec;
import io.github.khopland.tidemark.Feeds;
import io.github.khopland.tidemark.source.CursorCodec;
import io.github.khopland.tidemark.source.Page;
import io.github.khopland.tidemark.sql.JdbcFeedSource;
import io.github.khopland.tidemark.web.HttpApiSource;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import static org.assertj.core.api.Assertions.assertThat;

final class SqlAndHttpApiFeedTest {

    private HttpServer server;
    private URI baseUri;

    @RegisterExtension
    final FeedTester tester = FeedTester.of();

    @BeforeEach
    void startServer() throws IOException {
        server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/events", exchange -> {
            String query = exchange.getRequestURI().getQuery();
            String body = (query != null && query.contains("after=0"))
                ? "1:alpha\n2:beta"
                : "";
            byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
            exchange.sendResponseHeaders(bytes.length == 0 ? 204 : 200, bytes.length == 0 ? -1 : bytes.length);
            if (bytes.length > 0) {
                exchange.getResponseBody().write(bytes);
            }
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

    @Test
    void jdbcTableAndHttpApiFeedsWorkEndToEnd() throws Exception {
        try (Connection conn = tester.dataSource().getConnection();
             Statement st = conn.createStatement()) {
            st.execute("CREATE TABLE legacy_outbox (id bigint PRIMARY KEY, payload text NOT NULL)");
            st.execute("INSERT INTO legacy_outbox (id, payload) VALUES (1, 'row-1'), (2, 'row-2'), (3, 'row-3')");
        }

        JdbcFeedSource<String> sqlSource = JdbcFeedSource.table(
            tester.dataSource(), "legacy_outbox", "id", rs -> rs.getString("payload")
        );
        assertThat(sqlSource.latest("0")).isEqualTo(3L);
        assertThat(sqlSource.behind("0", 0L)).isEqualTo(3L);
        assertThat(sqlSource.behind("0", 2L)).isEqualTo(1L);

        HttpApiSource<String, Long> apiSource = HttpApiSource.of(
            (after, max) -> baseUri.resolve("/events?after=" + after + "&limit=" + max),
            CursorCodec.number(),
            0L,
            (body, cursor) -> {
                if (body.isBlank()) {
                    return Page.empty(cursor);
                }
                List<String> lines = body.lines().toList();
                long lastId = Long.parseLong(lines.getLast().split(":", 2)[0]);
                return Page.last(lines, lastId);
            }
        );

        List<String> sqlSeen = new CopyOnWriteArrayList<>();
        List<String> apiSeen = new CopyOnWriteArrayList<>();

        try (Feeds feeds = tester.node(b -> b
                .spec(FeedSpec.named("legacy-sql")
                    .from(sqlSource)
                    .options(o -> o.pageSize(2).pollInterval(Duration.ofSeconds(30)))
                    .forEach((entry, _) -> sqlSeen.add(entry.value().value())))
                .spec(FeedSpec.named("partner-api")
                    .from(apiSource)
                    .options(o -> o.pollInterval(Duration.ofSeconds(30)))
                    .forEach((entry, _) -> apiSeen.add(entry.value()))))) {
            tester.read(feeds);
            assertThat(sqlSeen).containsExactly("row-1", "row-2", "row-3");
            assertThat(apiSeen).containsExactly("1:alpha", "2:beta");
            assertThat(feeds.feed("legacy-sql").status().partitions().getFirst().lag()).isZero();
        }
    }
}
