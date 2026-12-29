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
 * Reads feeds on any number of nodes, with positions, leases, rate limits, and events in Postgres:
 *
 * <pre>{@code
 * Feeds feeds = Feeds.builder(dataSource)
 *     .spec(FeedSpec.named("releases")
 *         .from(WebFeedSource.of("https://example.com/releases.atom"))
 *         .forEach((entry, ctx) -> ctx.update(
 *             "INSERT INTO releases (id, title) VALUES (?, ?) ON CONFLICT (id) DO UPDATE SET title = EXCLUDED.title",
 *             entry.value().id(), entry.value().title())))
 *     .build();
 * feeds.start();
 * }</pre>
 */
public final class Feeds implements AutoCloseable {

    static final String REPLAY_LANE_PREFIX = "~replay/";
    private static final Duration HEALTH_TIMEOUT = Duration.ofSeconds(5);
    private static final Logger log = LoggerFactory.getLogger(Feeds.class);

    /** What there is once the feeds have started. */
    record Running(
        FeedStore store,
        FeedPoller poller,
        FeedKeeper keeper,
        Dispatcher dispatcher,
        @Nullable String notifyChannel
    ) {

        /** Has all partitions and replays of feeds read soon, or if {@code partition} isn't null that one and its replays. */
        void wake(Collection<String> feeds, @Nullable String partition) {
            store.wake(feeds, partition);
            dispatcher.signal();
            if (notifyChannel != null && !feeds.isEmpty()) {
                try {
                    store.notifyWake(notifyChannel, String.join(",", feeds));
                } catch (RuntimeException e) {
                    log.debug("Best-effort pg_notify on {} failed", notifyChannel, e);
                }
            }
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
        this.logs = new FeedLogs(config.codecs, config.upcasters, config.transactions, config.eventHeaders);
        config.specs.forEach(entry -> register(entry.spec(), entry.definitionType(), null));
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
     * Registers a declarative {@link FeedSpec}.
     *
     * @throws IllegalStateException after {@link #start()}
     */
    public <E> void register(FeedSpec<E> spec) {
        Objects.requireNonNull(spec, "spec");
        register(spec, null, null);
    }

    /**
     * Registers a class-based {@link FeedDefinition}.
     *
     * @throws IllegalStateException after {@link #start()}
     */
    public <E> void register(FeedDefinition<E> definition) {
        Objects.requireNonNull(definition, "definition");
        register(Objects.requireNonNull(definition.spec(), "FeedDefinition.spec() returned null"), definition.getClass(), null);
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
        publication.sinks().forEach((name, to) -> {
            String relayName = FeedPublication.relayName(publication.name(), name);
            RelayHandler<E> relay = new RelayHandler<>(new FeedLogSource<>(log, to.sink()), to.startAt());
            register(relay.toSpec(relayName), RelayHandler.class, relay);
        });
    }

    private synchronized <E> void register(FeedSpec<E> spec, @Nullable Class<?> definitionType, @Nullable RelayHandler<?> relay) {
        String name = spec.name();
        checkNotStarted(name);
        FeedOptions.Builder options = FeedOptions.builder();
        config.defaults.accept(options);
        spec.optionConfigurers().forEach(c -> c.accept(options));
        config.overrides.getOrDefault(name, _ -> {}).accept(options);
        Map<String, Feed<?>> next = new LinkedHashMap<>(feeds);
        if (next.putIfAbsent(name, new Feed<>(name, spec, options.build(), definitionType, relay)) != null) {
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

    /** Operates the feed of this definition class. */
    @SuppressWarnings("unchecked")
    public <E> FeedClient<E> of(Class<? extends FeedDefinition<E>> definitionClass) {
        return (FeedClient<E>) feed(Feed.resolveName(definitionClass));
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
     * Records a divergence detected between a shadow/canary feed and its baseline feed.
     */
    public void recordShadowDiff(
        String shadowFeed, String baselineFeed, String partition, @Nullable String cursor,
        String baselineHash, String shadowHash, @Nullable String detail
    ) {
        running().store().putShadowDiff(
            require(shadowFeed).name(), require(baselineFeed).name(), partition, cursor, baselineHash, shadowHash, detail);
    }

    /** Returns the most recent shadow divergences recorded for {@code shadowFeed}. */
    public List<ShadowDiff> shadowDiffs(String shadowFeed, int limit) {
        if (limit < 1) {
            throw new IllegalArgumentException("limit must be >= 1, not " + limit);
        }
        return running().store().shadowDiffs(require(shadowFeed).name(), limit);
    }

    /** Clears recorded shadow divergences for {@code shadowFeed}. */
    public void clearShadowDiffs(String shadowFeed) {
        running().store().clearShadowDiffs(require(shadowFeed).name());
    }

    /**
     * Promotes a verified shadow feed over its baseline: pauses {@code baselineFeed} and resumes
     * {@code shadowFeed} so the candidate takes over cleanly.
     */
    public void promoteShadow(String shadowFeed, String baselineFeed, String by) {
        String shadow = require(shadowFeed).name();
        String baseline = require(baselineFeed).name();
        Objects.requireNonNull(by, "by");
        feed(baseline).pause("Promoted shadow feed '" + shadow + "'", by);
        feed(shadow).resume();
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
     * Creates or updates the tables, opens the sources and starts reading.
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
        for (Feed<?> feed : feeds.values()) {
            if (feed.source() instanceof PublishedTopicSource<?> topic) {
                topic.bind(logs, feed.name());
            }
        }
        if (config.migrateSchema) {
            FeedSchema.migrate(config.dataSource, config.schema);
        } else {
            FeedSchema.check(config.dataSource, config.schema);
        }
        FeedStore store = new FeedStore(new Db(config.dataSource, config.schema, config.clockOffset));
        FeedObserver observer = config.observers.stream().<FeedObserver>map(QuietFeedObserver::new)
            .reduce(FeedObserver.NOOP, FeedObserver::and);
        FeedPoller poller = new FeedPoller(this::isRunning, config.dataSource, store, observer, Map.copyOf(config.contexts));
        final Dispatcher[] holder = new Dispatcher[1];
        WakeListener wakeListener = config.wakeMode == WakeMode.AUTO_LISTEN && config.readInBackground
            ? new WakeListener(config.dataSource, config.schema, () -> {
                Dispatcher d = holder[0];
                if (d != null) {
                    d.signal();
                }
            })
            : null;
        Dispatcher dispatcher = new Dispatcher(feeds, store, poller, config.lease, wakeListener);
        holder[0] = dispatcher;
        FeedKeeper keeper = new FeedKeeper(feeds.values(), config.keeperInterval, dispatcher::isOpen, store, logs);
        String notifyChannel = config.wakeMode == WakeMode.AUTO_LISTEN ? WakeListener.CHANNEL + "_" + config.schema : null;
        Running now = new Running(store, poller, keeper, dispatcher, notifyChannel);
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
            now.wake(feeds.keySet(), null);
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
     * Reads everything that is due, on all feeds, and returns when it has been read to its end or has failed.
     */
    public void readDue() throws InterruptedException {
        running().dispatcher().readDue(feeds.keySet());
    }

    /** Reads what is due of one feed; see {@link #readDue()}. */
    public void readDue(String feedName) throws InterruptedException {
        running().dispatcher().readDue(List.of(require(feedName).name()));
    }

    /**
     * Test support: returns every feed to where a first start leaves it.
     */
    public void resetForTests() {
        Running now = running();
        now.store().reset();
        createFeeds(now);
        pollNow();
    }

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

    private record RegisteredSpec(FeedSpec<?> spec, @Nullable Class<?> definitionType) {}

    public static final class Builder {
        private static final Duration SHORTEST_LEASE = Duration.ofMillis(300);

        private final DataSource dataSource;
        private String schema = FeedSchema.DEFAULT_NAME;
        private boolean migrateSchema = true;
        private Duration lease = Duration.ofSeconds(30);
        private Duration shutdownTimeout = Duration.ofSeconds(30);
        private EventCodecs codecs = EventCodecs.PLAIN;
        private UpcasterRegistry upcasters = UpcasterRegistry.empty();
        private TransactionBinding transactions = TransactionBinding.NONE;
        private Supplier<Map<String, String>> eventHeaders = Map::of;
        private final Map<Class<?>, Function<FeedContext, ?>> contexts = new HashMap<>();
        private Supplier<Duration> clockOffset = () -> Duration.ZERO;
        private final List<RegisteredSpec> specs = new ArrayList<>();
        private final List<FeedPublication<?>> publications = new ArrayList<>();
        private final List<FeedObserver> observers = new ArrayList<>();
        private final Map<String, Consumer<FeedOptions.Builder>> overrides = new LinkedHashMap<>();
        private Consumer<FeedOptions.Builder> defaults = _ -> {};
        private Duration keeperInterval = Duration.ofMinutes(1);
        private boolean readInBackground = true;
        private WakeMode wakeMode = WakeMode.POLL_ONLY;

        private Builder(DataSource dataSource) {
            this.dataSource = dataSource;
        }

        public Builder schema(String schema) {
            this.schema = FeedSchema.checkName(schema);
            return this;
        }

        public Builder migrateSchema(boolean migrateSchema) {
            this.migrateSchema = migrateSchema;
            return this;
        }

        public Builder lease(Duration lease) {
            if (lease.compareTo(SHORTEST_LEASE) < 0) {
                throw new IllegalArgumentException("lease must be >= " + SHORTEST_LEASE + ", not " + lease);
            }
            this.lease = lease;
            return this;
        }

        public Builder shutdownTimeout(Duration shutdownTimeout) {
            if (shutdownTimeout.isNegative()) {
                throw new IllegalArgumentException("shutdownTimeout must be >= 0, not " + shutdownTimeout);
            }
            this.shutdownTimeout = shutdownTimeout;
            return this;
        }

        public Builder codecs(EventCodecs codecs) {
            this.codecs = Objects.requireNonNull(codecs, "codecs");
            return this;
        }

        /** Registers schema-evolution {@link UpcasterRegistry} applied before decoding published events. */
        public Builder upcasters(UpcasterRegistry upcasters) {
            this.upcasters = Objects.requireNonNull(upcasters, "upcasters");
            return this;
        }

        public Builder transactions(TransactionBinding transactions) {
            this.transactions = Objects.requireNonNull(transactions, "transactions");
            return this;
        }

        public Builder eventHeaders(Supplier<Map<String, String>> eventHeaders) {
            this.eventHeaders = Objects.requireNonNull(eventHeaders, "eventHeaders");
            return this;
        }

        public <T> Builder context(Class<T> type, Function<FeedContext, ? extends T> maker) {
            contexts.put(Objects.requireNonNull(type, "type"), Objects.requireNonNull(maker, "maker"));
            return this;
        }

        public Builder clockOffset(Supplier<Duration> clockOffset) {
            this.clockOffset = Objects.requireNonNull(clockOffset, "clockOffset");
            return this;
        }

        /** Registers a declarative {@link FeedSpec}. */
        public Builder spec(FeedSpec<?> spec) {
            specs.add(new RegisteredSpec(Objects.requireNonNull(spec, "spec"), null));
            return this;
        }

        /** Registers multiple declarative {@link FeedSpec}s. */
        public Builder specs(Collection<? extends FeedSpec<?>> specs) {
            specs.forEach(this::spec);
            return this;
        }

        /** Registers a class-based {@link FeedDefinition}. */
        public Builder definition(FeedDefinition<?> definition) {
            Objects.requireNonNull(definition, "definition");
            specs.add(new RegisteredSpec(Objects.requireNonNull(definition.spec(), "FeedDefinition.spec() returned null"),
                definition.getClass()));
            return this;
        }

        /** Registers multiple class-based {@link FeedDefinition}s. */
        public Builder definitions(Collection<? extends FeedDefinition<?>> definitions) {
            definitions.forEach(this::definition);
            return this;
        }

        public Builder publish(FeedPublication<?> publication) {
            publications.add(Objects.requireNonNull(publication, "publication"));
            return this;
        }

        public Builder defaultFeedOptions(Consumer<FeedOptions.Builder> customizer) {
            this.defaults = defaults.andThen(customizer);
            return this;
        }

        public Builder overrideFeedOptions(Class<? extends FeedDefinition<?>> definitionClass, Consumer<FeedOptions.Builder> override) {
            return overrideFeedOptions(Feed.resolveName(definitionClass), override);
        }

        public Builder overrideFeedOptions(String feedName, Consumer<FeedOptions.Builder> override) {
            overrides.merge(feedName, override, Consumer::andThen);
            return this;
        }

        public Builder readInBackground(boolean readInBackground) {
            this.readInBackground = readInBackground;
            return this;
        }

        /** Configures cross-node wakeup strategy (default {@link WakeMode#AUTO_LISTEN}). */
        public Builder wakeMode(WakeMode wakeMode) {
            this.wakeMode = Objects.requireNonNull(wakeMode, "wakeMode");
            return this;
        }

        public Builder keeperInterval(Duration keeperInterval) {
            if (!keeperInterval.isPositive()) {
                throw new IllegalArgumentException("keeperInterval must be > 0");
            }
            this.keeperInterval = keeperInterval;
            return this;
        }

        public Builder observer(FeedObserver observer) {
            observers.add(Objects.requireNonNull(observer, "observer"));
            return this;
        }

        public Feeds build() {
            return new Feeds(this);
        }
    }
}
