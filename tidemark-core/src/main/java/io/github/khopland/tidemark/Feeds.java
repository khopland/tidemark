package io.github.khopland.tidemark;

import java.net.URI;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.Deque;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.Supplier;
import javax.sql.DataSource;

import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Reads feeds on any number of nodes, with the positions in Postgres:
 *
 * <pre>{@code
 * Feeds feeds = Feeds.builder(dataSource)
 *     .handler(new ReleasesFeed())
 *     .build();
 * feeds.start();
 * }</pre>
 *
 * <p>Run the same on every node. Each partition is read by one of them at a time, and by another when that one stops or dies.
 */
public final class Feeds implements AutoCloseable {

    static final String REPLAY_LANE_PREFIX = "~replay/";
    private static final Duration HEALTH_TIMEOUT = Duration.ofSeconds(5);
    private static final Logger log = LoggerFactory.getLogger(Feeds.class);

    /** What there is once the feeds have started. */
    record Running(FeedStore store, FeedPoller poller, FeedKeeper keeper, Dispatcher dispatcher) {

        /** Has all partitions and replays of feeds read soon, or if {@code partition} isn't null that one and its replays. */
        void wake(Collection<String> feeds, @Nullable String partition) {
            store.wake(feeds, partition);
            dispatcher.signal();
        }
    }

    private final Builder config;
    private final FeedLogs logs;
    /** Replaced, never changed. */
    private volatile Map<String, Feed<?>> feeds = Map.of();
    private volatile @Nullable Running running;
    private boolean started;
    private final Deque<AutoCloseable> opened = new ArrayDeque<>();

    private Feeds(Builder config) {
        this.config = config;
        this.logs = new FeedLogs(config.codecs, config.transactions, config.eventHeaders);
        config.handlers.forEach(this::register);
        config.publications.forEach(this::register);
    }

    /** @param dataSource the database for the positions, and for {@link FeedContext#connection()} */
    public static Builder builder(DataSource dataSource) {
        return new Builder(Objects.requireNonNull(dataSource, "dataSource"));
    }

    // -------------------------------------------------------------------------
    // Registering
    // -------------------------------------------------------------------------

    /**
     * Registers a feed.
     *
     * @throws IllegalStateException after {@link #start()}
     */
    public <E> void register(FeedHandler<E> handler) {
        register(Feed.resolveName(Objects.requireNonNull(handler, "handler").getClass()), handler);
    }

    /**
     * Registers where a {@link PublishedFeed} goes. Each of its sinks becomes a feed named
     * {@code <published feed>-to-<sink>}, which can be paused, sought, replayed and configured like any other.
     *
     * @throws IllegalStateException after {@link #start()}
     */
    public synchronized <E> void register(FeedPublication<E> publication) {
        checkNotStarted(publication.name());
        FeedLogs.Log<E> log = logs.register(publication);
        publication.sinks().forEach((name, to) -> register(FeedPublication.relayName(publication.name(), name),
            new RelayHandler<>(new FeedLogSource<>(log, to.sink()), to.startAt())));
    }

    private synchronized <E> void register(String name, FeedHandler<E> handler) {
        checkNotStarted(name);
        FeedOptions.Builder options = FeedOptions.builder();
        config.defaults.accept(options);
        handler.configure(options);
        config.overrides.getOrDefault(name, _ -> {}).accept(options);
        Map<String, Feed<?>> next = new LinkedHashMap<>(feeds);
        if (next.putIfAbsent(name, new Feed<>(name, handler, options.build())) != null) {
            throw new IllegalArgumentException("Duplicate feed name: '" + name + "'");
        }
        feeds = Collections.unmodifiableMap(next);
    }

    private void checkNotStarted(String name) {
        if (started) {
            throw new IllegalStateException("Cannot register feed '" + name + "' after start(); register all feeds before that");
        }
    }

    /** The registered feeds, in order. */
    public List<Feed<?>> feeds() {
        return List.copyOf(feeds.values());
    }

    public boolean isRegistered(String feedName) {
        return feeds.containsKey(feedName);
    }

    Feed<?> require(String name) {
        Feed<?> feed = feeds.get(Objects.requireNonNull(name, "name"));
        if (feed == null) {
            throw new UnknownFeedException(name);
        }
        return feed;
    }

    // -------------------------------------------------------------------------
    // Operating
    // -------------------------------------------------------------------------

    /** Operates the feed of this handler. */
    @SuppressWarnings("unchecked")
    public <E> FeedClient<E> of(Class<? extends FeedHandler<E>> feedClass) {
        return (FeedClient<E>) feed(Feed.resolveName(feedClass));
    }

    /** Operates what {@code sink} of the published {@code feed} has sent. */
    @SuppressWarnings("unchecked")
    public <E> FeedClient<FeedEvent<E>> sink(Class<? extends PublishedFeed<E>> feed, String sink) {
        return (FeedClient<FeedEvent<E>>) feed(FeedPublication.relayName(FeedPublication.resolveName(feed), sink));
    }

    /** @throws UnknownFeedException if no feed of this name is registered */
    public FeedClient<?> feed(String name) {
        return admin().feed(name);
    }

    /** Operates feeds by name. */
    public FeedAdmin admin() {
        Running now = running();
        return new FeedAdmin(this, now, now.store());
    }

    /**
     * How the feeds are doing, for a health check: which fail or are paused, and what {@link FeedOptions#healthOnError()} and
     * {@link FeedOptions#healthOnPause()} make of that. It reads the database only, not the sources, for at most five seconds
     * once it has a connection, and throws nothing if that fails.
     */
    public FeedHealth health() {
        Running now = running;
        if (now == null || !now.dispatcher().isOpen()) {
            return FeedHealth.stopped();
        }
        FeedStore store = now.store().withQueryTimeout(HEALTH_TIMEOUT);
        try {
            return FeedHealth.of(feeds(), store.rows(List.copyOf(feeds.keySet())), store.now());
        } catch (FeedException e) {
            return FeedHealth.unknown(e);
        }
    }

    // -------------------------------------------------------------------------
    // Publishing
    // -------------------------------------------------------------------------

    /**
     * Returns an implementation of {@code feed} that appends events to it. Make it once and hand it to
     * the code that appends, which then needs nothing else from here. {@link #start()} fails if the feed has no {@link FeedPublication}.
     */
    public <F extends PublishedFeed<?>> F publisher(Class<F> feed) {
        return logs.publisher(Objects.requireNonNull(feed, "feed"));
    }

    /** Whether a {@link FeedPublication} serves a document at {@code path}. */
    public boolean serves(String path) {
        return logs.serves(Objects.requireNonNull(path, "path"));
    }

    /**
     * Answers a request for a served document. Call it from your web framework for {@code GET} and
     * {@code HEAD}, after checking that the caller may read the feed, and send what it returns.
     *
     * @param path        path in the application, as given to {@link FeedPublication#serve}
     * @param address     the full address requested, with its query: the document's links are made from it
     * @param ifNoneMatch the request's {@code If-None-Match} header, if it has one
     * @return empty if nothing is served at {@code path}
     */
    public Optional<FeedResponse> serve(String path, URI address, @Nullable String ifNoneMatch) {
        return logs.serve(Objects.requireNonNull(path, "path"), Objects.requireNonNull(address, "address"), ifNoneMatch);
    }

    // -------------------------------------------------------------------------
    // Starting and stopping
    // -------------------------------------------------------------------------

    /** The schema that the tables are in. */
    public String schema() {
        return config.schema;
    }

    /** True from the end of {@link #start()} until {@link #close()}. */
    public boolean isRunning() {
        Running now = running;
        return now != null && now.dispatcher().isOpen();
    }

    /**
     * Creates or updates the tables, opens the sources and starts reading. Returns once the partitions of all sources are
     * known, unless that takes more than 30 seconds. Does nothing if the feeds are running, and starts them again after
     * {@link #close()}.
     */
    public synchronized void start() {
        if (isRunning()) {
            return;
        }
        started = true;
        for (String name : config.overrides.keySet()) {
            if (!isRegistered(name)) {
                throw new IllegalArgumentException("Feed options override configured for unknown feed '" + name
                    + "' (registered feeds: " + feeds.keySet() + ")");
            }
        }
        logs.attach();
        if (config.migrateSchema) {
            FeedSchema.migrate(config.dataSource, config.schema);
        } else {
            FeedSchema.check(config.dataSource, config.schema);
        }
        FeedStore store = new FeedStore(new Db(config.dataSource, config.schema, config.clockOffset));
        FeedObserver observer = config.observers.stream().<FeedObserver>map(QuietFeedObserver::new)
            .reduce(FeedObserver.NOOP, FeedObserver::and);
        FeedPoller poller = new FeedPoller(this::isRunning, config.dataSource, store, observer, Map.copyOf(config.contexts));
        Dispatcher dispatcher = new Dispatcher(feeds, store, poller, config.lease);
        FeedKeeper keeper = new FeedKeeper(feeds.values(), config.keeperInterval, dispatcher::isOpen, store, logs);
        Running now = new Running(store, poller, keeper, dispatcher);
        running = now;
        try {
            createFeeds(now);
            for (Feed<?> feed : feeds.values()) {
                try {
                    feed.source().open();
                } catch (Exception e) {
                    throw new FeedException("Failed to open the source of feed '" + feed.name() + "'", e);
                }
                opened.push(feed.source());
            }
            keeper.start();
            now.wake(feeds.keySet(), null); // a new version of the application may do better with what fails
            dispatcher.start(config.readInBackground);
        } catch (RuntimeException | Error e) {
            close();
            throw e;
        }
    }

    private void createFeeds(Running now) {
        now.store().create(feeds.values().stream()
            .map(feed -> FeedStore.Start.feed(feed.name(), feed.options().startPaused())).toList());
        logs.start(now.store(), sinks -> now.wake(sinks, null));
    }

    private Running running() {
        Running now = running;
        if (now == null) {
            throw new IllegalStateException("Feeds has not been started");
        }
        return now;
    }

    /** Looks for new partitions, and has every partition read soon. Then throws the first failure, if a source had one. */
    public void pollNow() {
        Running now = running();
        try {
            now.keeper().createAll();
        } finally {
            now.wake(feeds.keySet(), null);
        }
    }

    /**
     * Reads everything that is due, on all feeds, and returns when it has been read to its end or has failed, which
     * {@link FeedAdmin#statuses()} tells. For tests and scheduled jobs, with
     * {@link Builder#readInBackground(boolean) readInBackground(false)}.
     */
    public void readDue() throws InterruptedException {
        running().dispatcher().readDue(feeds.keySet());
    }

    /** Reads what is due of one feed; see {@link #readDue()}. */
    public void readDue(String feedName) throws InterruptedException {
        running().dispatcher().readDue(List.of(require(feedName).name()));
    }

    /**
     * Test support: returns every feed to where a first start leaves it. Deletes all partitions with their cursors, replays,
     * history, deduplication keys and pause flags, and every published feed's events, and then registers the feeds again. For
     * tests that share a database; never for a live system.
     *
     * @throws IllegalStateException if the feeds have not started
     */
    public void resetForTests() {
        Running now = running();
        now.store().reset();
        createFeeds(now);
        pollNow();
    }

    /**
     * Stops reading. Pages that are being handled may finish, for as long as {@link Builder#shutdownTimeout} says, and other
     * nodes read on from there at once. The {@link DataSource} is left open.
     */
    @Override
    public synchronized void close() {
        Running now = running;
        if (now != null && now.dispatcher().isOpen()) {
            now.dispatcher().close(config.shutdownTimeout);
            now.keeper().stop();
            while (!opened.isEmpty()) {
                try {
                    opened.pop().close();
                } catch (Exception e) {
                    log.warn("Failed to close a feed source", e);
                }
            }
        }
    }

    public static final class Builder {
        private static final Duration SHORTEST_LEASE = Duration.ofMillis(300);

        private final DataSource dataSource;
        private String schema = FeedSchema.DEFAULT_NAME;
        private boolean migrateSchema = true;
        private Duration lease = Duration.ofSeconds(30);
        private Duration shutdownTimeout = Duration.ofSeconds(30);
        private EventCodecs codecs = EventCodecs.PLAIN;
        private TransactionBinding transactions = TransactionBinding.NONE;
        private Supplier<Map<String, String>> eventHeaders = Map::of;
        private final Map<Class<?>, Function<FeedContext, ?>> contexts = new HashMap<>();
        private Supplier<Duration> clockOffset = () -> Duration.ZERO;
        private final List<FeedHandler<?>> handlers = new ArrayList<>();
        private final List<FeedPublication<?>> publications = new ArrayList<>();
        private final List<FeedObserver> observers = new ArrayList<>();
        private final Map<String, Consumer<FeedOptions.Builder>> overrides = new LinkedHashMap<>();
        private Consumer<FeedOptions.Builder> defaults = _ -> {};
        private Duration keeperInterval = Duration.ofMinutes(1);
        private boolean readInBackground = true;

        private Builder(DataSource dataSource) {
            this.dataSource = dataSource;
        }

        /** The schema for the tables (default {@value FeedSchema#DEFAULT_NAME}). */
        public Builder schema(String schema) {
            this.schema = FeedSchema.checkName(schema);
            return this;
        }

        /** Whether {@link Feeds#start()} creates and updates the tables (default true), or only checks them. */
        public Builder migrateSchema(boolean migrateSchema) {
            this.migrateSchema = migrateSchema;
            return this;
        }

        /**
         * How long a partition stays with a node that has died before another reads it (default 30 s). A node that lives renews
         * it, so a page may take longer. A short one makes a node that is only slow lose its partitions.
         */
        public Builder lease(Duration lease) {
            if (lease.compareTo(SHORTEST_LEASE) < 0) {
                throw new IllegalArgumentException("lease must be >= " + SHORTEST_LEASE + ", not " + lease);
            }
            this.lease = lease;
            return this;
        }

        /** How long {@link Feeds#close()} lets pages finish before it interrupts their handlers (default 30 s). */
        public Builder shutdownTimeout(Duration shutdownTimeout) {
            if (shutdownTimeout.isNegative()) {
                throw new IllegalArgumentException("shutdownTimeout must be >= 0, not " + shutdownTimeout);
            }
            this.shutdownTimeout = shutdownTimeout;
            return this;
        }

        /**
         * How the events of {@linkplain #publish published feeds} are stored (default {@link EventCodecs#PLAIN}, which only
         * takes strings and bytes). Use {@code new JacksonEventCodecs()} for JSON.
         */
        public Builder codecs(EventCodecs codecs) {
            this.codecs = Objects.requireNonNull(codecs, "codecs");
            return this;
        }

        /** Which transaction events are appended in when none is given (default {@link TransactionBinding#NONE}). */
        public Builder transactions(TransactionBinding transactions) {
            this.transactions = Objects.requireNonNull(transactions, "transactions");
            return this;
        }

        /**
         * Gives every event of {@linkplain #publish published feeds} these headers, so that the code that appends needn't know of
         * them. Asked for each time events are appended, on the thread that does it, such as for the {@code traceparent} of the
         * current trace. If it throws, so does the append. See {@link PublishedFeed#withHeaders}.
         */
        public Builder eventHeaders(Supplier<Map<String, String>> eventHeaders) {
            this.eventHeaders = Objects.requireNonNull(eventHeaders, "eventHeaders");
            return this;
        }

        /**
         * Lets handlers use something of another library in the transaction of a page, as {@code ctx.get(type)}. What
         * {@code maker} returns can write with {@link FeedContext#beforeCommit} and {@link FeedContext#afterCommit}.
         */
        public <T> Builder context(Class<T> type, Function<FeedContext, ? extends T> maker) {
            contexts.put(Objects.requireNonNull(type, "type"), Objects.requireNonNull(maker, "maker"));
            return this;
        }

        /** Test support: moves the clock that says when something is due. */
        public Builder clockOffset(Supplier<Duration> clockOffset) {
            this.clockOffset = Objects.requireNonNull(clockOffset, "clockOffset");
            return this;
        }

        public Builder handler(FeedHandler<?> handler) {
            handlers.add(Objects.requireNonNull(handler, "handler"));
            return this;
        }

        public Builder handlers(Collection<? extends FeedHandler<?>> handlers) {
            handlers.forEach(this::handler);
            return this;
        }

        /** Publishes a feed of this application; see {@link FeedPublication}. */
        public Builder publish(FeedPublication<?> publication) {
            publications.add(Objects.requireNonNull(publication, "publication"));
            return this;
        }

        /** Sets options of every feed, before each handler's {@link FeedHandler#configure}. */
        public Builder defaultFeedOptions(Consumer<FeedOptions.Builder> customizer) {
            this.defaults = defaults.andThen(customizer);
            return this;
        }

        /** Sets options of one feed, after its {@link FeedHandler#configure}. */
        public Builder overrideFeedOptions(Class<? extends FeedHandler<?>> feedClass, Consumer<FeedOptions.Builder> override) {
            return overrideFeedOptions(Feed.resolveName(feedClass), override);
        }

        /** Sets options of one feed, after its {@link FeedHandler#configure}. */
        public Builder overrideFeedOptions(String feedName, Consumer<FeedOptions.Builder> override) {
            overrides.merge(feedName, override, Consumer::andThen);
            return this;
        }

        /** Whether feeds are read all the time (default true), or only by {@link Feeds#readDue()}. */
        public Builder readInBackground(boolean readInBackground) {
            this.readInBackground = readInBackground;
            return this;
        }

        /** How often to look for new partitions and delete what is old (default 1 minute). */
        public Builder keeperInterval(Duration keeperInterval) {
            if (!keeperInterval.isPositive()) {
                throw new IllegalArgumentException("keeperInterval must be > 0");
            }
            this.keeperInterval = keeperInterval;
            return this;
        }

        /** Registers a {@link FeedObserver} told of every page read. */
        public Builder observer(FeedObserver observer) {
            observers.add(Objects.requireNonNull(observer, "observer"));
            return this;
        }

        public Feeds build() {
            return new Feeds(this);
        }
    }
}
