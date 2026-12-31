package io.github.khopland.tidemark.test;

import java.io.IOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.IntStream;
import javax.sql.DataSource;

import io.github.khopland.tidemark.FeedDirection;
import io.github.khopland.tidemark.FeedSpec;
import io.github.khopland.tidemark.Feeds;
import io.github.khopland.tidemark.KeyErrorPolicy;
import io.github.khopland.tidemark.Outcome;
import io.github.khopland.tidemark.PoisonPolicy;
import io.github.khopland.tidemark.Position;
import io.github.khopland.tidemark.Priority;
import io.github.khopland.tidemark.ShadowComparator;
import io.github.khopland.tidemark.sql.JdbcFeedSource;
import io.github.khopland.tidemark.studio.TidemarkStudio;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;

/**
 * Studio with something of everything to look at, on an embedded Postgres. Not a test: the frontend is developed against it.
 *
 * <pre>
 * mvn install -DskipTests
 * mvn -pl tidemark-test exec:java -Dexec.classpathScope=test -Dexec.mainClass=io.github.khopland.tidemark.test.StudioDemo
 * </pre>
 *
 * <p>Then open {@code http://localhost:8091/tidemark/studio}, or run {@code npm run dev} in {@code tidemark-studio/frontend}. The
 * port can be given as an argument.
 */
public final class StudioDemo {

    private static final String MOUNT = "/tidemark/studio";
    private static final String ORDER = "{\"id\":%s,\"customer\":\"c-%s\",\"amount\":%s}";

    private StudioDemo() {}

    public static void main(String[] args) throws Exception {
        int port = args.length > 0 ? Integer.parseInt(args[0]) : 8091;
        TestDatabase database = TestDatabase.create();
        DataSource dataSource = database.dataSource();
        execute(dataSource, "CREATE TABLE price (sku text)");
        // A table, since dead letters can only be retried, and ranges replayed, from a source that can be asked for them
        execute(dataSource, "CREATE TABLE payment (id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY, payload text NOT NULL)");
        execute(dataSource, "INSERT INTO payment (payload) SELECT '" + ORDER.formatted("' || i || '", "' || i % 300 || '", "' || i % 997 || '")
            + "' FROM generate_series(1, 400) i");

        MemoryFeed<String> orders = MemoryFeed.partitioned("asia", "eu", "us");
        JdbcFeedSource<String> payments = JdbcFeedSource.table(dataSource, "payment", "id", rs -> rs.getString("payload"));
        MemoryFeed<String> inventory = MemoryFeed.partitioned("oslo", "bergen");
        MemoryFeed<String> shipments = MemoryFeed.of();
        MemoryFeed<String> customers = MemoryFeed.of();
        MemoryFeed<String> prices = MemoryFeed.of();
        MemoryFeed<String> products = MemoryFeed.of();

        AtomicInteger ids = new AtomicInteger(4_000);
        for (int i = 0; i < 60; i++) {
            append(ids, orders, inventory, shipments, customers, prices);
        }
        products.append(IntStream.range(0, 900).mapToObj(i -> "{\"sku\":\"SKU-" + i + "\"}").toList());
        inventory.appendTo("bergen", List.of("{\"sku\":\"SKU-7\",\"count\":-3}"));

        Feeds feeds = Feeds.builder(dataSource)
            .defaultFeedOptions(o -> o.pollInterval(Duration.ofSeconds(1)).retryBackoff(Duration.ofSeconds(1), Duration.ofSeconds(20)))
            .spec(FeedSpec.named("orders").from(orders).priority(Priority.HIGH).dedupBy(e -> e.value())
                .forEach((_, _) -> {}))
            .spec(FeedSpec.named("payments").from(payments).upstream("orders").poisonPolicy(PoisonPolicy.DEAD_LETTER)
                .onEntry((entry, _) -> number(entry.value().value()) % 97 == 0
                    ? Outcome.deadLetter("The card issuer refused the charge: insufficient funds") : Outcome.ok()))
            .spec(FeedSpec.named("inventory").from(inventory).upstream("orders").forEach((entry, _) -> {
                if (entry.value().contains(":-3")) {
                    throw new IllegalStateException("violates check constraint \"stock_count_check\": count must be >= 0");
                }
            }))
            .spec(FeedSpec.named("shipments").from(shipments).upstream("payments", "inventory").keyBy(e -> "order-" + number(e.value()) % 50)
                .commitLanes(4).onKeyError(KeyErrorPolicy.PARK_KEY).forEach((entry, _) -> {
                    if (number(entry.value()) % 50 == 13) {
                        throw new IllegalStateException("The carrier has no route to postal code 9170");
                    }
                }))
            .spec(FeedSpec.named("customers-to-crm").from(customers).priority(Priority.LOW).forEach((_, _) -> {}))
            .spec(FeedSpec.named("prices").from(prices).forEach((_, _) -> {}))
            .spec(FeedSpec.named("prices-v2").from(prices)
                .shadowOf("prices", ShadowComparator.comparing(e -> number(e.value()) * 125 / 100,
                    e -> number(e.value()) % 41 == 0 ? number(e.value()) * 115 / 100 : number(e.value()) * 125 / 100))
                .forEach((entry, ctx) -> ctx.update("INSERT INTO price (sku) VALUES (?)", entry.value())))
            .spec(FeedSpec.named("product-import").from(products).direction(FeedDirection.BACKWARD).pageSize(100).forEach((_, _) -> {}))
            .build();
        feeds.start();
        feeds.feed("customers-to-crm").pause("CRM maintenance until 14:00", "kari");
        feeds.feed("payments").replay(Position.BEGINNING, Position.cursor("60"));

        Thread.ofVirtual().start(() -> {
            while (true) {
                append(ids, orders, inventory, shipments, customers, prices);
                try {
                    execute(dataSource, "INSERT INTO payment (payload) VALUES ('" + order(ids.incrementAndGet()) + "')");
                    Thread.sleep(ThreadLocalRandom.current().nextInt(100, 900));
                } catch (InterruptedException | SQLException e) {
                    return;
                }
            }
        });

        TidemarkStudio studio = new TidemarkStudio(feeds);
        HttpServer server = HttpServer.create(new InetSocketAddress(InetAddress.getLoopbackAddress(), port), 0);
        server.createContext(MOUNT, exchange -> answer(studio, exchange));
        server.start();
        System.out.println("Studio is at http://localhost:" + port + MOUNT);
        Thread.currentThread().join();
    }

    @SafeVarargs
    private static void append(AtomicInteger ids, MemoryFeed<String>... feeds) {
        for (MemoryFeed<String> feed : feeds) {
            for (String partition : feed.partitions()) {
                if (ThreadLocalRandom.current().nextInt(3) > 0) {
                    feed.appendTo(partition, List.of(order(ids.incrementAndGet())));
                }
            }
        }
    }

    private static String order(int id) {
        return ORDER.formatted(id, id % 300, id % 997);
    }

    private static int number(String entry) {
        return Integer.parseInt(entry.replaceFirst("\\{\"id\":(\\d+).*", "$1"));
    }

    private static void answer(TidemarkStudio studio, HttpExchange exchange) throws IOException {
        try (exchange) {
            Map<String, String> query = new HashMap<>();
            String raw = exchange.getRequestURI().getRawQuery();
            for (String part : raw == null ? new String[0] : raw.split("&")) {
                int equals = part.indexOf('=');
                if (equals > 0) {
                    query.put(decode(part.substring(0, equals)), decode(part.substring(equals + 1)));
                }
            }
            TidemarkStudio.Response response = studio.handle(exchange.getRequestMethod(),
                exchange.getRequestURI().getPath().substring(MOUNT.length()), query, "demo");
            exchange.getResponseHeaders().set("Content-Type", response.contentType());
            exchange.sendResponseHeaders(response.status(), response.body().length);
            exchange.getResponseBody().write(response.body());
        }
    }

    private static String decode(String text) {
        return URLDecoder.decode(text, StandardCharsets.UTF_8);
    }

    private static void execute(DataSource dataSource, String sql) throws SQLException {
        try (Connection connection = dataSource.getConnection(); Statement statement = connection.createStatement()) {
            statement.execute(sql);
        }
    }
}
