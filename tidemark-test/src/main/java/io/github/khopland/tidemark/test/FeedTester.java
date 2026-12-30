package io.github.khopland.tidemark.test;

import java.time.Duration;
import java.util.ArrayDeque;
import java.util.Deque;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiConsumer;
import java.util.function.Consumer;
import javax.sql.DataSource;

import io.github.khopland.tidemark.FeedClient;
import io.github.khopland.tidemark.FeedSpec;
import io.github.khopland.tidemark.Feeds;

import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.extension.AfterEachCallback;
import org.junit.jupiter.api.extension.BeforeEachCallback;
import org.junit.jupiter.api.extension.ExtensionContext;

/**
 * Runs feeds in a test, on a database of its own. They are read when the test says so, and time passes when it says so:
 *
 * <pre>{@code
 * MemoryFeed<String> source = MemoryFeed.of();
 *
 * @RegisterExtension
 * final FeedTester tester = FeedTester.of(ordersSpec);
 *
 * @Test
 * void storesOrders() {
 *     source.append("order-1");
 *     tester.read();
 *     // look in tester.dataSource()
 * }
 * }</pre>
 */
public final class FeedTester implements BeforeEachCallback, AfterEachCallback, AutoCloseable {

    private final BiConsumer<Feeds.Builder, DataSource> configuration;
    private final AtomicReference<Duration> offset = new AtomicReference<>(Duration.ZERO);
    private final Deque<Feeds> nodes = new ArrayDeque<>();
    private @Nullable TestDatabase database;
    private @Nullable Feeds feeds;

    private FeedTester(BiConsumer<Feeds.Builder, DataSource> configuration) {
        this.configuration = configuration;
    }

    /** Starts an empty {@link Feeds} instance before each test. */
    public static FeedTester of() {
        return of((_, _) -> {});
    }

    /** Starts feeds before each test. */
    public static FeedTester of(Consumer<Feeds.Builder> configuration) {
        Objects.requireNonNull(configuration, "configuration");
        return new FeedTester((builder, _) -> configuration.accept(builder));
    }

    /** Starts feeds before each test, passing the test database {@link DataSource} for extensions. */
    public static FeedTester of(BiConsumer<Feeds.Builder, DataSource> configuration) {
        return new FeedTester(Objects.requireNonNull(configuration, "configuration"));
    }

    /** Starts the feeds of these specs before each test. */
    public static FeedTester of(FeedSpec<?>... specs) {
        return of(builder -> {
            for (FeedSpec<?> spec : specs) {
                builder.spec(spec);
            }
        });
    }

    /** For use without {@code @RegisterExtension}. Close it after the test. */
    public FeedTester start() {
        database = TestDatabase.create();
        DataSource ds = database.dataSource();
        feeds = node(builder -> configuration.accept(builder, ds));
        return this;
    }

    @Override
    public void beforeEach(ExtensionContext context) {
        start();
    }

    @Override
    public void afterEach(ExtensionContext context) {
        close();
    }

    @Override
    public void close() {
        try {
            while (!nodes.isEmpty()) {
                nodes.pop().close();
            }
        } finally {
            if (database != null) {
                database.close();
            }
        }
    }

    public Feeds feeds() {
        return started(feeds);
    }

    public FeedClient<?> feed(String name) {
        return feeds().feed(name);
    }

    public DataSource dataSource() {
        return database().dataSource();
    }

    public TestDatabase database() {
        return started(database);
    }

    private static <T> T started(@Nullable T value) {
        if (value == null) {
            throw new IllegalStateException("The feeds of a test start before it, not with it");
        }
        return value;
    }

    /** Starts more feeds on the same database and clock, as another node does. They stop after the test. */
    public Feeds node(Consumer<Feeds.Builder> configuration) {
        return node(database().newPool(10), configuration);
    }

    /** Starts a node that gets its connections from {@code dataSource}, which may fail on purpose. */
    public Feeds node(DataSource dataSource, Consumer<Feeds.Builder> configuration) {
        Feeds.Builder builder = Feeds.builder(dataSource).readInBackground(false).clockOffset(offset::get);
        configuration.accept(builder);
        Feeds node = builder.build();
        nodes.push(node);
        node.start();
        return node;
    }

    /** Reads everything that is due. */
    public void read() {
        read(feeds());
    }

    /** Reads what is due of one feed. */
    public void read(String feed) {
        try {
            feeds().readDue(feed);
        } catch (InterruptedException e) {
            throw interrupted(e);
        }
    }

    /** Reads everything that is due on a {@link #node}. */
    public void read(Feeds node) {
        try {
            node.readDue();
        } catch (InterruptedException e) {
            throw interrupted(e);
        }
    }

    private static IllegalStateException interrupted(InterruptedException e) {
        Thread.currentThread().interrupt();
        return new IllegalStateException("Interrupted while reading", e);
    }

    /** Lets time pass for what is due, how long keys and events are kept, and leases. */
    public FeedTester advanceClock(Duration by) {
        offset.updateAndGet(now -> now.plus(by));
        return this;
    }
}
