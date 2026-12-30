package io.github.khopland.tidemark.publish;

import java.net.URI;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.sql.Connection;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.HashMap;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.Supplier;
import java.util.stream.Collectors;

import io.github.khopland.tidemark.FeedAdmin;
import io.github.khopland.tidemark.FeedEvent;
import io.github.khopland.tidemark.FeedException;
import io.github.khopland.tidemark.FeedExtension;
import io.github.khopland.tidemark.FeedStatus;
import io.github.khopland.tidemark.PartitionStatus;

import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** Published feeds at run time: appending, waking readers, reading, serving documents, and retention. */
final class FeedLogs {

    private static final Logger logger = LoggerFactory.getLogger(FeedLogs.class);
    private static final Duration WAKE_DELAY = Duration.ofMillis(100);
    private static final int MAX_DELETE_BATCHES = 200;
    private static final int MAX_QUERY_LIMIT = 1_000;
    private static final String RESERVED_HEADERS = "tidemark-";

    private record Document<E>(Log<E> log, FeedFormat<E> format) {}

    private record Started(PublishStore store, Consumer<Collection<String>> wake, @Nullable Supplier<FeedAdmin> admin) {}

    final class Log<E> {
        final FeedPublication<E> publication;
        private final Set<String> consumers = ConcurrentHashMap.newKeySet();
        private volatile @Nullable EventCodec<E> codec;
        private volatile long id;

        Log(FeedPublication<E> publication) {
            this.publication = publication;
        }

        void addConsumer(String feedName) {
            consumers.add(feedName);
        }

        Set<String> consumers() {
            return consumers;
        }

        boolean hasReaders() {
            return !publication.sinks().isEmpty() || !consumers.isEmpty();
        }

        @SuppressWarnings("unchecked")
        void attach() {
            codec = (EventCodec<E>) codecs.codecFor(publication.eventType());
            if (codec == null) {
                throw new IllegalStateException("No codec for " + publication.eventType().getTypeName()
                    + ", the events of published feed '" + publication.name()
                    + "'; set some with PublishedFeeds.Builder.codecs, such as new JacksonEventCodecs()");
            }
        }

        private EventCodec<E> codec() {
            return Objects.requireNonNull(codec, "codec");
        }

        PublishStore.Events events(long after, long upto, int limit, boolean newestFirst, int number) {
            return started().store().events(id, after, upto, limit, newestFirst, number);
        }

        long positionAt(Instant time) {
            events(0, 0, 0, false, PublishStore.NUMBER_ALL);
            return started().store().positionAt(id, time);
        }

        long behind(long position) {
            return started().store().eventsBehind(id, position);
        }

        List<FeedEvent<E>> decode(List<PublishStore.Event> rows) {
            List<FeedEvent<E>> events = new ArrayList<>(rows.size());
            for (PublishStore.Event row : rows) {
                try {
                    UpcasterRegistry.Result upgraded = upcasters.apply(row.payload(), row.contentType(), row.headers());
                    E value = Objects.requireNonNull(codec().decode(upgraded.payload()), "decoded to null");
                    events.add(new FeedEvent<>(publication.name(), row.position(), row.id(), row.key(), value,
                        row.contentType(), upgraded.payload(), upgraded.headers(), row.appendedAt(), row.publishedAt()));
                } catch (Exception e) {
                    throw new FeedException(
                        "Failed to decode event " + row.position() + " of published feed '" + publication.name() + "'", e);
                }
            }
            return events;
        }
    }

    private final Map<String, Log<?>> logs = new ConcurrentHashMap<>();
    private final Map<String, Document<?>> documents = new ConcurrentHashMap<>();
    private final Set<Class<?>> publishers = ConcurrentHashMap.newKeySet();
    private final Set<Log<?>> appendedTo = ConcurrentHashMap.newKeySet();
    private final AtomicBoolean waking = new AtomicBoolean();
    private final EventCodecs codecs;
    private final UpcasterRegistry upcasters;
    private final TransactionBinding transactions;
    private final Supplier<Map<String, String>> headers;
    private volatile boolean attached;
    private volatile @Nullable Started started;

    FeedLogs(EventCodecs codecs, UpcasterRegistry upcasters, TransactionBinding transactions, Supplier<Map<String, String>> headers) {
        this.codecs = codecs;
        this.upcasters = upcasters;
        this.transactions = transactions;
        this.headers = headers;
    }

    <E> Log<E> register(FeedPublication<E> publication) {
        Log<E> added = new Log<>(publication);
        for (String path : publication.documents().keySet()) {
            Document<?> other = documents.get(path);
            if (other != null) {
                throw new IllegalArgumentException("Published feeds '" + other.log().publication.name() + "' and '"
                    + publication.name() + "' are both served at " + path);
            }
        }
        if (logs.putIfAbsent(publication.name(), added) != null) {
            throw new IllegalArgumentException("Duplicate published feed name: '" + publication.name() + "'");
        }
        publication.documents().forEach((path, format) -> documents.put(path, new Document<>(added, format)));
        return added;
    }

    Collection<Log<?>> allLogs() {
        return logs.values();
    }

    <F extends PublishedFeed<?>> F publisher(Class<F> feed) {
        F publisher = FeedPublisher.implement(this, feed);
        if (attached) {
            published(feed);
        }
        publishers.add(feed);
        return publisher;
    }

    @SuppressWarnings("unchecked")
    <E> PublishedFeedReader<E> reader(Class<? extends PublishedFeed<E>> feed) {
        Log<E> log = (Log<E>) published(feed);
        return new LogReader<>(log);
    }

    Log<?> requireLog(Class<?> feed, String consumerFeed) {
        String name = FeedPublication.resolveName(feed);
        Log<?> published = logs.get(name);
        if (published == null) {
            throw new IllegalArgumentException("Feed '" + consumerFeed + "' consumes published feed '" + name
                + "', which isn't published by this application: add a FeedPublication of " + feed.getSimpleName()
                + " (published: " + new TreeSet<>(logs.keySet()) + ")");
        }
        return published;
    }

    private Log<?> published(Class<?> feed) {
        String name = FeedPublication.resolveName(feed);
        Log<?> published = logs.get(name);
        if (published == null) {
            throw new IllegalArgumentException("'" + name + "' isn't published by this application: add a FeedPublication of "
                + feed.getSimpleName() + " (published: " + new TreeSet<>(logs.keySet()) + ")");
        }
        return published;
    }

    void attach() {
        publishers.forEach(this::published);
        logs.values().forEach(Log::attach);
        attached = true;
    }

    void start(PublishStore store, Consumer<Collection<String>> wake, @Nullable Supplier<FeedAdmin> admin) {
        Map<String, Long> ids = store.ensureLogs(logs.keySet());
        logs.forEach((name, log) -> log.id = Objects.requireNonNull(ids.get(name), "Missing feed_log row for " + name));
        appendedTo.clear();
        started = new Started(store, wake, admin);
    }

    void reset() {
        Started s = started();
        s.store().reset();
        start(s.store(), s.wake(), s.admin());
    }

    private Started started() {
        Started s = started;
        if (s == null) {
            throw new IllegalStateException("PublishedFeeds has not been started");
        }
        return s;
    }

    // -------------------------------------------------------------------------
    // Appending
    // -------------------------------------------------------------------------

    void append(
        @Nullable Connection connection, @Nullable TransactionBinding given, Class<?> feed, Map<String, String> own,
        List<@Nullable String> keys, List<?> events
    ) {
        if (connection == null && given == null && FeedExtension.isHandling()) {
            throw new IllegalStateException(feed.getSimpleName() + ".append(...) inside a feed handler would append again when the page is"
                + " retried; use on(ctx.connection()).append(...)");
        }
        if (keys.stream().anyMatch(key -> key != null && key.indexOf('\0') >= 0)) {
            throw new IllegalArgumentException("An event key can't contain a NUL character, which Postgres can't store");
        }
        @SuppressWarnings("unchecked")
        Log<Object> to = (Log<Object>) published(feed);
        PublishStore store = started().store();
        EventCodec<Object> codec = to.codec();
        List<byte[]> payloads = events.stream().map(event -> codec.encode(Objects.requireNonNull(event, "event"))).toList();
        Map<String, String> all = new LinkedHashMap<>(headers.get());
        all.putAll(own);
        all.forEach(FeedLogs::checkHeader);
        TransactionBinding.Work work = new TransactionBinding.Work() {
            @Override
            public void run(Connection conn) {
                store.append(conn, to.id, codec.contentType(), all, keys, payloads);
            }

            @Override
            public void wakeReaders(boolean committed) {
                wake(to, committed);
            }
        };
        if (connection != null) {
            store.append(connection, to.id, codec.contentType(), all, keys, payloads);
            wake(to, false);
            return;
        }
        boolean joined;
        try {
            joined = Objects.requireNonNullElse(given, transactions).join(work);
        } catch (SQLException e) {
            throw new FeedException("Failed to append to a published feed", e);
        }
        if (!joined) {
            store.append(null, to.id, codec.contentType(), all, keys, payloads);
            wake(to, true);
        }
    }

    private static void checkHeader(@Nullable String name, @Nullable String value) {
        boolean allowedReserved = UpcasterRegistry.TYPE_HEADER.equals(name) || UpcasterRegistry.VERSION_HEADER.equals(name);
        if (name == null || name.isBlank() || (name.startsWith(RESERVED_HEADERS) && !allowedReserved)) {
            throw new IllegalArgumentException("A header's name can't be blank or start with '" + RESERVED_HEADERS + "', as '" + name + "' does");
        }
        if (value == null || name.indexOf('\0') >= 0 || value.indexOf('\0') >= 0) {
            throw new IllegalArgumentException("Header '" + name + "' has no value, or a NUL character, which Postgres can't store");
        }
    }

    private void wake(Log<?> appended, boolean committed) {
        if (!appended.hasReaders()) {
            return;
        }
        appendedTo.add(appended);
        if (waking.compareAndSet(false, true)) {
            Thread.ofVirtual().name("tidemark-publish-wake").start(() -> {
                try {
                    if (!committed) {
                        Thread.sleep(WAKE_DELAY);
                    }
                    while (!appendedTo.isEmpty()) {
                        List<String> readers = new ArrayList<>();
                        for (Log<?> woken : List.copyOf(appendedTo)) {
                            appendedTo.remove(woken);
                            woken.publication.sinks().keySet().forEach(
                                sink -> readers.add(FeedPublication.relayName(woken.publication.name(), sink)));
                            readers.addAll(woken.consumers());
                        }
                        started().wake().accept(readers);
                        Thread.sleep(WAKE_DELAY);
                    }
                } catch (InterruptedException | RuntimeException e) {
                    appendedTo.clear();
                    logger.debug("Failed to wake readers of published feeds; they poll on their interval", e);
                }
                waking.set(false);
                appendedTo.stream().findAny().ifPresent(late -> wake(late, false));
            });
        }
    }

    // -------------------------------------------------------------------------
    // Direct reader API (PublishedFeedReader)
    // -------------------------------------------------------------------------

    private static final class LogReader<E> implements PublishedFeedReader<E> {
        private final Log<E> log;

        LogReader(Log<E> log) {
            this.log = log;
        }

        @Override
        public String name() {
            return log.publication.name();
        }

        @Override
        public Page<E> readForward(long after, int limit) {
            if (limit < 0) {
                throw new IllegalArgumentException("limit must be >= 0, not " + limit);
            }
            if (limit == 0 || after == Long.MAX_VALUE) {
                PublishStore.Events meta = log.events(0, 0, 0, false, PublishStore.NUMBER_ALL);
                return new Page<>(List.of(), meta.trimmed(), meta.last(), false);
            }
            PublishStore.Events read = log.events(after, Long.MAX_VALUE, limit + 1, false, limit + 1);
            boolean more = read.rows().size() > limit;
            List<FeedEvent<E>> events = log.decode(more ? read.rows().subList(0, limit) : read.rows());
            return new Page<>(events, read.trimmed(), read.last(), more);
        }

        @Override
        public Page<E> readBackward(long uptoInclusive, int limit) {
            if (limit < 0) {
                throw new IllegalArgumentException("limit must be >= 0, not " + limit);
            }
            if (limit == 0 || uptoInclusive <= 0) {
                PublishStore.Events meta = log.events(0, 0, 0, false, PublishStore.NUMBER_ALL);
                return new Page<>(List.of(), meta.trimmed(), meta.last(), false);
            }
            PublishStore.Events read = log.events(0, uptoInclusive, limit + 1, true, PublishStore.NUMBER_ALL);
            boolean more = read.rows().size() > limit;
            List<FeedEvent<E>> events = log.decode(more ? read.rows().subList(0, limit) : read.rows());
            return new Page<>(events, read.trimmed(), read.last(), more);
        }

        @Override
        public long latestPosition() {
            return log.events(0, 0, 0, false, PublishStore.NUMBER_ALL).last();
        }

        @Override
        public long trimmedPosition() {
            return log.events(0, 0, 0, false, 0).trimmed();
        }

        @Override
        public long positionAt(Instant time) {
            return log.positionAt(Objects.requireNonNull(time, "time"));
        }

        @Override
        public long behind(long position) {
            return log.behind(position);
        }
    }

    // -------------------------------------------------------------------------
    // Serving
    // -------------------------------------------------------------------------

    boolean serves(String path) {
        return documents.containsKey(path);
    }

    Optional<FeedResponse> serve(String path, URI address, @Nullable String ifNoneMatch) {
        Document<?> document = documents.get(path);
        return document == null ? Optional.empty() : Optional.of(respond(document, address, ifNoneMatch));
    }

    private record Query(@Nullable Long before, @Nullable Long after, @Nullable Instant at, @Nullable Long limit) {

        static Query of(URI address) {
            Map<String, String> given = new HashMap<>();
            for (String parameter : Objects.requireNonNullElse(address.getRawQuery(), "").split("&", -1)) {
                int equals = parameter.indexOf('=');
                if (equals > 0) {
                    given.put(parameter.substring(0, equals), parameter.substring(equals + 1));
                }
            }
            Query query = new Query(value(given, "before", "a number", Long::valueOf), value(given, "after", "a number", Long::valueOf),
                value(given, "at", "an ISO-8601 instant", text -> Instant.parse(URLDecoder.decode(text, StandardCharsets.UTF_8))),
                value(given, "limit", "a number", Long::valueOf));
            if (query.before != null && query.after != null) {
                throw new IllegalArgumentException("before and after cannot both be set");
            }
            if (query.limit != null && (query.limit < 0 || query.limit > MAX_QUERY_LIMIT)) {
                throw new IllegalArgumentException("limit must be between 0 and " + MAX_QUERY_LIMIT);
            }
            return query;
        }

        private static <T> @Nullable T value(Map<String, String> given, String name, String what, Function<String, T> parse) {
            String text = given.get(name);
            try {
                return text != null ? parse.apply(text) : null;
            } catch (RuntimeException e) {
                throw new IllegalArgumentException(name + " must be " + what, e);
            }
        }
    }

    private <E> FeedResponse respond(Document<E> document, URI address, @Nullable String ifNoneMatch) {
        Query query;
        try {
            query = Query.of(address);
        } catch (IllegalArgumentException e) {
            return new FeedResponse(400, "text/plain;charset=UTF-8", "",
                Objects.toString(e.getMessage()).getBytes(StandardCharsets.UTF_8));
        }
        String type = document.format().contentType();
        byte[] body;
        try {
            body = document.format().render(page(document.log(), address, query));
        } catch (FeedException e) {
            throw e;
        } catch (Exception e) {
            throw new FeedException("Failed to write published feed '" + document.log().publication.name() + "' as " + type, e);
        }
        String etag = etag(body);
        boolean unchanged = ifNoneMatch != null && Arrays.stream(ifNoneMatch.split(",", -1)).map(String::strip)
            .anyMatch(tag -> tag.equals("*") || tag.equals(etag) || tag.equals("W/" + etag));
        return new FeedResponse(unchanged ? 304 : 200, type, etag, unchanged ? new byte[0] : body);
    }

    private <E> FeedPage<E> page(Log<E> log, URI address, Query query) {
        int max = query.limit() != null ? query.limit().intValue() : log.publication.eventsPerDocument();
        Long at = query.at() != null ? log.positionAt(query.at()) : null;
        Long after = query.after() != null || query.before() != null ? query.after() : at;
        PublishStore.Events read = log.events(after != null ? after : 0,
            query.before() != null ? query.before() - 1 : Long.MAX_VALUE, max == 0 ? 0 : max + 1, after == null,
            query.before() != null ? 0 : after != null ? max + 1 : PublishStore.NUMBER_ALL);
        boolean more = max > 0 && read.rows().size() > max;
        List<FeedEvent<E>> events = log.decode(more ? read.rows().subList(0, max) : read.rows());
        URI older = after == null && more ? olderThan(address, events.getLast().position()) : null;
        Instant updated = events.isEmpty() ? read.createdAt()
            : (after != null ? events.getLast() : events.getFirst()).publishedAt();
        return new FeedPage<>(log.publication.name(), events, address, older, updated, read.trimmed(), read.last(), more, at);
    }

    private static URI olderThan(URI address, long position) {
        String[] parts = address.toString().split("#", 2)[0].split("\\?", 2);
        String kept = parts.length < 2 ? "" : Arrays.stream(parts[1].split("&", -1))
            .filter(parameter -> !parameter.isEmpty() && !parameter.startsWith("before=")).map(parameter -> parameter + "&")
            .collect(Collectors.joining());
        return URI.create(parts[0] + "?" + kept + "before=" + position);
    }

    private static String etag(byte[] body) {
        try {
            return '"' + HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(body), 0, 16) + '"';
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("Every JDK has SHA-256", e);
        }
    }

    // -------------------------------------------------------------------------
    // Retention
    // -------------------------------------------------------------------------

    private long sent(Log<?> log) {
        FeedPublication<?> publication = log.publication;
        List<String> readers = new ArrayList<>(publication.sinks().size() + log.consumers().size());
        publication.sinks().keySet().forEach(sink -> readers.add(FeedPublication.relayName(publication.name(), sink)));
        readers.addAll(log.consumers());
        Supplier<FeedAdmin> adminSupplier = started().admin();
        if (readers.isEmpty() || adminSupplier == null) {
            return 0;
        }
        FeedAdmin admin = adminSupplier.get();
        List<PartitionStatus> partitions = new ArrayList<>(readers.size());
        for (FeedStatus status : admin.snapshot(readers, false).statuses()) {
            List<PartitionStatus> found = status.partitions();
            if (found.isEmpty()) {
                return 0;
            }
            partitions.addAll(found);
        }
        return partitions.stream()
            .filter(p -> !p.completed())
            .mapToLong(p -> p.cursor() != null ? Long.parseLong(p.cursor()) : 0L)
            .min()
            .orElse(Long.MAX_VALUE);
    }

    void deleteOldEvents() {
        for (Log<?> log : logs.values()) {
            try {
                log.events(0, 0, 0, false, PublishStore.NUMBER_ALL);
                Duration retention = log.publication.retention();
                if (retention == null) {
                    continue; // keepForever()
                }
                long upto = log.publication.keepUntilSent() ? sent(log) : Long.MAX_VALUE;
                long deleted = PublishStore.BATCH;
                for (int i = 0; i < MAX_DELETE_BATCHES && deleted == PublishStore.BATCH && !Thread.currentThread().isInterrupted(); i++) {
                    deleted = started().store().trimEvents(log.id, upto, retention);
                }
            } catch (RuntimeException e) {
                if (!Thread.currentThread().isInterrupted()) {
                    logger.warn("Failed to delete old events of published feed '{}'; trying again later", log.publication.name(), e);
                }
            }
        }
    }
}
