package io.github.khopland.tidemark.publish;

import java.net.URI;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.function.Supplier;
import javax.sql.DataSource;

import io.github.khopland.tidemark.Entry;
import io.github.khopland.tidemark.Feed;
import io.github.khopland.tidemark.FeedClient;
import io.github.khopland.tidemark.FeedEvent;
import io.github.khopland.tidemark.FeedExtension;
import io.github.khopland.tidemark.FeedSpec;
import io.github.khopland.tidemark.Feeds;
import io.github.khopland.tidemark.StartAt;
import io.github.khopland.tidemark.TransactionalSink;
import io.github.khopland.tidemark.source.ReverseCursorSource;

import org.jspecify.annotations.Nullable;

/**
 * Manages transactional feed publishing in Postgres ({@code feed_log} and {@code feed_event}).
 *
 * <p>Attach to {@link Feeds} via {@link Feeds.Builder#extension(FeedExtension)} so sinks, local
 * topic consumers, wakeups, and retention run on {@link Feeds}'s cluster infrastructure, or call
 * {@link #start()} standalone if this application only appends and serves HTTP feeds:
 *
 * <pre>{@code
 * PublishedFeeds publishing = PublishedFeeds.builder(dataSource)
 *     .codecs(new JacksonEventCodecs())
 *     .publish(FeedPublication.of(OrderEvents.class)
 *         .to("kafka", KafkaSink.topic("orders", "kafka:9092"))
 *         .serve("/feeds/orders.atom", AtomFormat.of("Orders", this::toItem)))
 *     .build();
 *
 * Feeds feeds = Feeds.builder(dataSource)
 *     .extension(publishing)
 *     .build();
 * feeds.start();
 * OrderEvents orderEvents = publishing.publisher(OrderEvents.class);
 * }</pre>
 */
public final class PublishedFeeds implements FeedExtension, AutoCloseable {

    private final Builder config;
    private final FeedLogs logs;
    private final List<FeedLogs.Log<?>> registered = new ArrayList<>();
    private volatile boolean started;
    private volatile @Nullable Host attachedHost;

    private PublishedFeeds(Builder config) {
        this.config = config;
        this.logs = new FeedLogs(config.codecs, config.upcasters, config.transactions, config.eventHeaders);
        config.publications.forEach(this::register);
    }

    public static Builder builder(DataSource dataSource) {
        return new Builder(Objects.requireNonNull(dataSource, "dataSource"));
    }

    /** Registers a {@link FeedPublication} before starting. */
    public synchronized <E> void register(FeedPublication<E> publication) {
        if (started) {
            throw new IllegalStateException("Cannot register publication '" + publication.name() + "' after start()");
        }
        FeedLogs.Log<E> log = logs.register(publication);
        registered.add(log);
        Host host = attachedHost;
        if (host != null) {
            registerSinks(host, log);
        }
    }

    /** Returns an implementation of {@code feed} that appends events to it. */
    public <F extends PublishedFeed<?>> F publisher(Class<F> feed) {
        return logs.publisher(Objects.requireNonNull(feed, "feed"));
    }

    /**
     * Returns a direct {@link PublishedFeedReader} for {@code feed}, suitable for custom HTTP
     * controllers (such as legacy {@code /api/feed/{name}/{sequence}} and {@code /limit} endpoints).
     */
    public <E> PublishedFeedReader<E> reader(Class<? extends PublishedFeed<E>> feed) {
        return logs.reader(Objects.requireNonNull(feed, "feed"));
    }

    /**
     * Creates a local multi-consumer source backed directly by {@code publishedFeed}'s event table.
     * Pair with {@link FeedSpec.Named#from} (and optionally {@link FeedSpec#startAt(StartAt)}).
     */
    public <E> ReverseCursorSource<FeedEvent<E>, Long> topic(Class<? extends PublishedFeed<E>> publishedFeed) {
        return new PublishedTopicSource<>(logs, publishedFeed);
    }

    /**
     * Convenience builder for a {@link FeedSpec} reading a local {@link PublishedFeed} starting at
     * {@link StartAt#OLDEST}, with upstream DAG lineage wired automatically.
     */
    public <E> FeedSpec<FeedEvent<E>> fromPublished(String consumerName, Class<? extends PublishedFeed<E>> publishedFeed) {
        return fromPublished(consumerName, publishedFeed, StartAt.OLDEST);
    }

    /**
     * Convenience builder for a {@link FeedSpec} reading a local {@link PublishedFeed} starting at
     * {@code startAt}, with upstream DAG lineage wired automatically.
     */
    public <E> FeedSpec<FeedEvent<E>> fromPublished(String consumerName, Class<? extends PublishedFeed<E>> publishedFeed, StartAt startAt) {
        PublishedTopicSource<E> source = new PublishedTopicSource<>(logs, publishedFeed);
        return FeedSpec.named(consumerName)
            .from(source)
            .startAt(startAt)
            .upstream(source.publishedName());
    }

    /** Operates what {@code sink} of {@code feed} has sent on {@code feeds}. */
    @SuppressWarnings("unchecked")
    public <E> FeedClient<FeedEvent<E>> sink(Feeds feeds, Class<? extends PublishedFeed<E>> feed, String sink) {
        Objects.requireNonNull(feeds, "feeds");
        return (FeedClient<FeedEvent<E>>) feeds.feed(FeedPublication.relayName(FeedPublication.resolveName(feed), sink));
    }

    /** Whether a {@link FeedPublication} serves a document at {@code path}. */
    public boolean serves(String path) {
        return logs.serves(Objects.requireNonNull(path, "path"));
    }

    /** Answers a request for a served document at {@code path}. */
    public Optional<FeedResponse> serve(String path, URI address, @Nullable String ifNoneMatch) {
        return logs.serve(Objects.requireNonNull(path, "path"), Objects.requireNonNull(address, "address"), ifNoneMatch);
    }

    /** Runs retention trimming once across all published feeds (called automatically by {@link Feeds} keeper). */
    public void deleteOldEvents() {
        logs.deleteOldEvents();
    }

    /**
     * Starts publishing standalone (without attaching to {@link Feeds}). Only needed when this
     * application appends and/or serves documents without any sinks or local consumers.
     */
    public synchronized void start() {
        if (started) {
            return;
        }
        if (config.migrateSchema) {
            PublishSchema.migrate(config.dataSource, config.schema);
        } else {
            PublishSchema.check(config.dataSource, config.schema);
        }
        logs.attach();
        PublishStore store = new PublishStore(new PublishDb(config.dataSource, config.schema, config.clockOffset));
        logs.start(store, _ -> {}, null);
        started = true;
    }

    /** Test support: wipes {@code feed_event} and {@code feed_log} and recreates log rows. */
    public synchronized void resetForTests() {
        logs.reset();
    }

    @Override
    public void close() {
        // Nothing to close when standalone; sink sources are closed by Feeds.
    }

    // -------------------------------------------------------------------------
    // FeedExtension integration with Feeds
    // -------------------------------------------------------------------------

    @Override
    public synchronized void onBuild(Host host) {
        this.attachedHost = host;
        for (FeedLogs.Log<?> log : registered) {
            registerSinks(host, log);
        }
    }

    @Override
    public synchronized void onStart(Host host) {
        String schema = config.schemaExplicit ? config.schema : host.schema();
        boolean migrate = config.migrateSchemaExplicit ? config.migrateSchema : host.migrateSchema();
        Supplier<Duration> clock = config.clockOffsetExplicit ? config.clockOffset : host.clockOffset();
        if (migrate) {
            PublishSchema.migrate(config.dataSource, schema);
        } else {
            PublishSchema.check(config.dataSource, schema);
        }
        logs.attach();
        for (Feed<?> feed : host.feeds().feeds()) {
            if (feed.source() instanceof PublishedTopicSource<?> topic) {
                topic.bind(feed.name());
            }
        }
        PublishStore store = new PublishStore(new PublishDb(config.dataSource, schema, clock));
        logs.start(store, host::wake, host::admin);
        started = true;
    }

    @Override
    public void onKeep(Host host) {
        logs.deleteOldEvents();
    }

    @Override
    public void onResetForTests(Host host) {
        logs.reset();
    }

    @Override
    public void onClose() {
        close();
    }

    private <E> void registerSinks(Host host, FeedLogs.Log<E> log) {
        log.publication.sinks().forEach((name, to) -> {
            String relayName = FeedPublication.relayName(log.publication.name(), name);
            FeedLogSource<E> source = new FeedLogSource<>(log, to.sink());
            FeedSpec<FeedEvent<E>> spec = FeedSpec.named(relayName)
                .from(source)
                .startAt(to.startAt())
                .forEachPage((entries, ctx) -> {
                    List<FeedEvent<E>> events = entries.stream().map(Entry::value).toList();
                    if (to.sink() instanceof TransactionalSink<E> txSink) {
                        txSink.send(events, ctx);
                    } else {
                        // External sink: never touches ctx.connection(), so no DB connection is held while sending.
                        to.sink().send(events);
                    }
                });
            host.registerRelay(spec);
        });
    }

    public static final class Builder {
        private final DataSource dataSource;
        private String schema = PublishSchema.DEFAULT_NAME;
        private boolean schemaExplicit;
        private boolean migrateSchema = true;
        private boolean migrateSchemaExplicit;
        private Supplier<Duration> clockOffset = () -> Duration.ZERO;
        private boolean clockOffsetExplicit;
        private EventCodecs codecs = EventCodecs.PLAIN;
        private UpcasterRegistry upcasters = UpcasterRegistry.empty();
        private TransactionBinding transactions = TransactionBinding.NONE;
        private Supplier<Map<String, String>> eventHeaders = Map::of;
        private final List<FeedPublication<?>> publications = new ArrayList<>();

        private Builder(DataSource dataSource) {
            this.dataSource = dataSource;
        }

        public Builder schema(String schema) {
            this.schema = io.github.khopland.tidemark.FeedExtension.checkSchema(schema);
            this.schemaExplicit = true;
            return this;
        }

        public Builder migrateSchema(boolean migrateSchema) {
            this.migrateSchema = migrateSchema;
            this.migrateSchemaExplicit = true;
            return this;
        }

        public Builder clockOffset(Supplier<Duration> clockOffset) {
            this.clockOffset = Objects.requireNonNull(clockOffset, "clockOffset");
            this.clockOffsetExplicit = true;
            return this;
        }

        public Builder codecs(EventCodecs codecs) {
            this.codecs = Objects.requireNonNull(codecs, "codecs");
            return this;
        }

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

        public Builder publish(FeedPublication<?> publication) {
            publications.add(Objects.requireNonNull(publication, "publication"));
            return this;
        }

        public Builder publications(Collection<? extends FeedPublication<?>> publications) {
            publications.forEach(this::publish);
            return this;
        }

        public PublishedFeeds build() {
            return new PublishedFeeds(this);
        }
    }
}
