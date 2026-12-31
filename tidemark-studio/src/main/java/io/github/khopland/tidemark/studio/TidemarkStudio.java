package io.github.khopland.tidemark.studio;

import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

import io.github.khopland.tidemark.DeadLetter;
import io.github.khopland.tidemark.Feed;
import io.github.khopland.tidemark.FeedAdmin;
import io.github.khopland.tidemark.FeedClient;
import io.github.khopland.tidemark.FeedHealth;
import io.github.khopland.tidemark.FeedHistoryEntry;
import io.github.khopland.tidemark.FeedStatus;
import io.github.khopland.tidemark.Feeds;
import io.github.khopland.tidemark.ParkedKey;
import io.github.khopland.tidemark.PartitionStatus;
import io.github.khopland.tidemark.PeekPage;
import io.github.khopland.tidemark.Position;
import io.github.khopland.tidemark.ReplayStatus;
import io.github.khopland.tidemark.ShadowDiff;
import io.github.khopland.tidemark.UnknownFeedException;

import org.jspecify.annotations.Nullable;

/**
 * Zero-dependency, framework-agnostic embeddable Ops Console for {@link Feeds}.
 *
 * <p>Mount behind your application's authentication (or auto-mounted on {@code localhost} when
 * Spring Boot DevTools is active). Never opens a port of its own.
 *
 * <p>{@link #handle} knows nothing of the request's headers, so whoever calls it must refuse a {@code POST} that a browser sends
 * from another site, as {@code StudioEndpoints} of the Spring Boot starter does.
 */
public final class TidemarkStudio {

    public static final class Response {
        private final int status;
        private final String contentType;
        private final byte[] body;

        public Response(int status, String contentType, byte[] body) {
            this.status = status;
            this.contentType = Objects.requireNonNull(contentType, "contentType");
            this.body = Objects.requireNonNull(body, "body");
        }

        public int status() { return status; }
        public String contentType() { return contentType; }
        public byte[] body() { return body; }
    }

    private static final String HTML = "text/html; charset=utf-8";
    private static final String JSON = "application/json; charset=utf-8";

    private final Feeds feeds;

    public TidemarkStudio(Feeds feeds) {
        this.feeds = Objects.requireNonNull(feeds, "feeds");
    }

    /**
     * Handles an HTTP request relative to the studio mount prefix (for example {@code /},
     * {@code /api/overview}, {@code /api/feeds/orders/pause}).
     */
    public Response handle(String method, String relativePath, Map<String, String> query) {
        return handle(method, relativePath, query, null);
    }

    /**
     * Handles an HTTP request relative to the studio mount prefix with an optional authenticated
     * operator identity. When {@code authenticatedActor} is non-blank, it always takes precedence
     * over any {@code by} query parameter so callers cannot spoof audit actors.
     */
    public Response handle(String method, String relativePath, Map<String, String> query, @Nullable String authenticatedActor) {
        String path = normalize(relativePath);
        try {
            if ("GET".equalsIgnoreCase(method)) {
                if ("/".equals(path) || "/index.html".equals(path)) {
                    return page();
                }
                if ("/api/overview".equals(path)) {
                    return json(200, overviewJson());
                }
                if (path.startsWith("/api/feeds/")) {
                    String rest = path.substring("/api/feeds/".length());
                    int slash = rest.indexOf('/');
                    if (slash > 0) {
                        String feed = rest.substring(0, slash);
                        String sub = rest.substring(slash + 1);
                        if ("dead-letters".equals(sub)) {
                            int limit = parseInt(query.get("limit"), 100);
                            return json(200, deadLettersJson(feeds.feed(feed).deadLetters(limit)));
                        }
                        if ("shadow-diffs".equals(sub)) {
                            int limit = parseInt(query.get("limit"), 100);
                            return json(200, shadowDiffsJson(feeds.shadowDiffs(feed, limit)));
                        }
                        if ("parked-keys".equals(sub)) {
                            int limit = parseInt(query.get("limit"), 100);
                            return json(200, parkedKeysJson(feeds.feed(feed).parkedKeys(limit)));
                        }
                        if ("history".equals(sub)) {
                            int limit = parseInt(query.get("limit"), 100);
                            return json(200, historyJson(feeds.feed(feed).history(limit)));
                        }
                        if ("replays".equals(sub)) {
                            return json(200, replaysJson(feeds.feed(feed).replays()));
                        }
                        if ("peek".equals(sub)) {
                            int limit = parseInt(query.get("limit"), 10);
                            String cursor = query.get("cursor");
                            FeedClient<?> client = client(feed, query);
                            Position pos = cursor == null || cursor.isBlank() ? Position.CURRENT : parsePosition(cursor);
                            PeekPage<?> page = client.peek(pos, limit);
                            return json(200, peekJson(page));
                        }
                    }
                }
                return json(404, "{\"error\":\"Not found\"}");
            }
            if ("POST".equalsIgnoreCase(method) && path.startsWith("/api/feeds/")) {
                String rest = path.substring("/api/feeds/".length());
                int slash = rest.indexOf('/');
                if (slash > 0) {
                    String feed = rest.substring(0, slash);
                    String action = rest.substring(slash + 1);
                    String actor = authenticatedActor != null && !authenticatedActor.isBlank()
                        ? authenticatedActor
                        : Objects.requireNonNullElse(query.get("by"), "studio");
                    String reason = Objects.requireNonNullElse(query.get("reason"), "Paused from Tidemark Studio");
                    return switch (action) {
                        case "pause" -> {
                            client(feed, query).pause(reason, actor);
                            yield json(200, "{\"ok\":true,\"action\":\"pause\",\"actor\":\"" + esc(actor) + "\"}");
                        }
                        case "resume" -> {
                            client(feed, query).resume();
                            yield json(200, "{\"ok\":true,\"action\":\"resume\"}");
                        }
                        case "poll" -> {
                            client(feed, query).pollNow();
                            yield json(200, "{\"ok\":true,\"action\":\"poll\"}");
                        }
                        case "reset" -> {
                            client(feed, query).reset();
                            yield json(200, "{\"ok\":true,\"action\":\"reset\"}");
                        }
                        case "seek" -> {
                            Position target = parsePosition(Objects.requireNonNullElse(query.get("position"), "BEGINNING"));
                            client(feed, query).seek(target);
                            yield json(200, "{\"ok\":true,\"action\":\"seek\"}");
                        }
                        case "skip-failing" -> {
                            int count = parseInt(query.get("count"), 1);
                            feeds.feed(feed).skipFailing(count);
                            yield json(200, "{\"ok\":true,\"action\":\"skip-failing\",\"count\":" + count + "}");
                        }
                        case "clear-dedup" -> {
                            int cleared = feeds.feed(feed).clearDeduplicationKeys();
                            yield json(200, "{\"ok\":true,\"action\":\"clear-dedup\",\"cleared\":" + cleared + "}");
                        }
                        case "promote" -> {
                            String baseline = query.get("baseline");
                            if (baseline == null || baseline.isBlank()) {
                                baseline = feeds.feeds().stream()
                                    .filter(f -> f.name().equals(feed))
                                    .map(Feed::shadowBaseline)
                                    .filter(Objects::nonNull)
                                    .findFirst()
                                    .orElse(null);
                            }
                            feeds.promoteShadow(feed, baseline, actor);
                            yield json(200, "{\"ok\":true,\"action\":\"promote\",\"actor\":\"" + esc(actor)
                                + "\",\"baseline\":" + (baseline != null ? "\"" + esc(baseline) + "\"" : "null") + "}");
                        }
                        case "retry-dead-letters" -> {
                            int retried = feeds.feed(feed).retryDeadLetters();
                            yield json(200, "{\"ok\":true,\"retried\":" + retried + "}");
                        }
                        case "discard-parked-key" -> {
                            String key = query.get("key");
                            if (key == null || key.isBlank()) {
                                yield json(400, "{\"error\":\"Missing key parameter\"}");
                            }
                            int discarded = feeds.feed(feed).discardParkedKey(key);
                            yield json(200, "{\"ok\":true,\"discarded\":" + discarded + "}");
                        }
                        default -> {
                            if (action.startsWith("retry-dead-letter/")) {
                                long id = Long.parseLong(action.substring("retry-dead-letter/".length()));
                                boolean retried = feeds.feed(feed).retryDeadLetter(id);
                                yield json(200, "{\"ok\":true,\"retried\":" + retried + "}");
                            }
                            if (action.startsWith("discard-dead-letter/")) {
                                long id = Long.parseLong(action.substring("discard-dead-letter/".length()));
                                feeds.feed(feed).discardDeadLetter(id);
                                yield json(200, "{\"ok\":true,\"discarded\":" + id + "}");
                            }
                            yield json(404, "{\"error\":\"Unknown action\"}");
                        }
                    };
                }
            }
            return json(405, "{\"error\":\"Method not allowed\"}");
        } catch (UnknownFeedException e) {
            return json(404, "{\"error\":\"" + esc(e.getMessage()) + "\"}");
        } catch (Exception e) {
            return json(500, "{\"error\":\"" + esc(Objects.requireNonNullElse(e.getMessage(), e.toString())) + "\"}");
        }
    }

    /** The feed, or one partition of it if the request names one. */
    private FeedClient<?> client(String feed, Map<String, String> query) {
        String partition = query.get("partition");
        FeedClient<?> client = feeds.feed(feed);
        return partition == null || partition.isBlank() ? client : client.partition(partition);
    }

    private static Position parsePosition(String raw) {
        return switch (raw.trim().toUpperCase(java.util.Locale.ROOT)) {
            case "BEGINNING" -> Position.BEGINNING;
            case "LATEST" -> Position.LATEST;
            case "CURRENT" -> Position.CURRENT;
            default -> Position.cursor(raw);
        };
    }

    private String overviewJson() {
        FeedHealth health = feeds.health();
        FeedAdmin.Snapshot snapshot = feeds.isRunning() ? feeds.admin().snapshot(true) : null;
        List<FeedStatus> statuses = snapshot != null ? snapshot.statuses() : List.of();
        Map<String, Feed<?>> byName = feeds.feeds().stream()
            .collect(java.util.stream.Collectors.toMap(Feed::name, f -> f));
        StringBuilder sb = new StringBuilder(1024);
        sb.append("{\"health\":\"").append(health.status()).append('"');
        sb.append(",\"running\":").append(feeds.isRunning());
        sb.append(",\"schema\":\"").append(esc(feeds.schema())).append('"');
        sb.append(",\"at\":").append(quoted(snapshot != null ? snapshot.at() : null));
        sb.append(",\"error\":").append(quoted(health.error()));
        sb.append(",\"problems\":[");
        for (int i = 0; i < health.problems().size(); i++) {
            if (i > 0) sb.append(',');
            FeedHealth.Problem p = health.problems().get(i);
            sb.append("{\"feed\":").append(quoted(p.feed()));
            sb.append(",\"partition\":").append(quoted(p.partition()));
            sb.append(",\"kind\":").append(quoted(p.kind()));
            sb.append(",\"effect\":").append(quoted(p.effect()));
            sb.append(",\"since\":").append(quoted(p.since()));
            sb.append(",\"detail\":").append(quoted(p.detail())).append('}');
        }
        sb.append("],\"feeds\":[");
        for (int i = 0; i < statuses.size(); i++) {
            if (i > 0) sb.append(',');
            FeedStatus s = statuses.get(i);
            Feed<?> meta = byName.get(s.feed());
            String shadowOf = meta != null ? meta.shadowBaseline() : null;
            int shadowDiffCount = shadowOf != null ? feeds.shadowDiffs(s.feed(), 1_000).size() : 0;
            sb.append("{\"name\":\"").append(esc(s.feed())).append('"');
            sb.append(",\"paused\":").append(s.paused());
            sb.append(",\"pausedAt\":").append(quoted(s.pausedAt()));
            sb.append(",\"pausedReason\":").append(quoted(s.pausedReason()));
            sb.append(",\"pausedBy\":").append(quoted(s.pausedBy()));
            sb.append(",\"source\":").append(quoted(meta != null ? meta.source().description() : null));
            sb.append(",\"deduplicated\":").append(s.deduplicated());
            sb.append(",\"pollIntervalMs\":").append(meta != null ? meta.options().pollInterval().toMillis() : "null");
            sb.append(",\"poisonPolicy\":").append(quoted(meta != null ? meta.options().poisonPolicy() : null));
            sb.append(",\"direction\":\"").append(s.direction()).append('"');
            sb.append(",\"priority\":\"").append(meta != null ? meta.priority() : "NORMAL").append('"');
            sb.append(",\"commitLanes\":").append(meta != null ? meta.commitLanes() : 1);
            sb.append(",\"effectivePageSize\":").append(meta != null ? meta.effectivePageSize() : 0);
            sb.append(",\"deadLetters\":").append(s.deadLetters());
            sb.append(",\"shadowOf\":").append(shadowOf != null ? "\"" + esc(shadowOf) + "\"" : "null");
            sb.append(",\"shadowDiffs\":").append(shadowDiffCount);
            sb.append(",\"upstreams\":[");
            int u = 0;
            for (String up : meta != null ? meta.upstreamFeeds() : Set.<String>of()) {
                if (u++ > 0) sb.append(',');
                sb.append('"').append(esc(up)).append('"');
            }
            sb.append("],\"partitions\":[");
            List<PartitionStatus> parts = s.partitions();
            for (int j = 0; j < parts.size(); j++) {
                if (j > 0) sb.append(',');
                PartitionStatus p = parts.get(j);
                sb.append("{\"name\":\"").append(esc(p.partition())).append('"');
                sb.append(",\"paused\":").append(p.paused());
                sb.append(",\"ingested\":").append(p.itemsIngested());
                sb.append(",\"rejected\":").append(p.itemsRejected());
                sb.append(",\"failures\":").append(p.failures());
                sb.append(",\"lag\":").append(p.lag() != null ? p.lag() : "null");
                sb.append(",\"cursor\":").append(p.cursor() != null ? "\"" + esc(p.cursor()) + "\"" : "null");
                sb.append(",\"lastError\":").append(quoted(p.lastError()));
                sb.append(",\"failingSince\":").append(quoted(p.failingSince()));
                sb.append(",\"lastPolledAt\":").append(quoted(p.lastPolledAt()));
                sb.append(",\"lastMovedAt\":").append(quoted(p.lastMovedAt()));
                sb.append(",\"partitionPaused\":").append(p.partitionPaused());
                sb.append(",\"pausedAt\":").append(quoted(p.pausedAt()));
                sb.append(",\"pausedReason\":").append(quoted(p.pausedReason()));
                sb.append(",\"pausedBy\":").append(quoted(p.pausedBy()));
                sb.append(",\"completed\":").append(p.completed());
                sb.append(",\"completedAt\":").append(quoted(p.completedAt()));
                sb.append('}');
            }
            sb.append("]}");
        }
        sb.append("]}");
        return sb.toString();
    }

    private static String peekJson(PeekPage<?> page) {
        StringBuilder sb = new StringBuilder(512);
        sb.append("{\"partition\":\"").append(esc(page.partition())).append('"');
        sb.append(",\"from\":\"").append(esc(page.cursor())).append('"');
        sb.append(",\"next\":\"").append(esc(page.nextCursor())).append('"');
        sb.append(",\"more\":").append(page.more());
        sb.append(",\"entries\":[");
        List<?> entries = page.entries();
        for (int i = 0; i < entries.size(); i++) {
            if (i > 0) sb.append(',');
            sb.append('"').append(esc(String.valueOf(entries.get(i)))).append('"');
        }
        sb.append("]}");
        return sb.toString();
    }

    private static String historyJson(List<FeedHistoryEntry> entries) {
        StringBuilder sb = new StringBuilder(entries.size() * 140 + 8);
        sb.append('[');
        for (int i = 0; i < entries.size(); i++) {
            if (i > 0) sb.append(',');
            FeedHistoryEntry h = entries.get(i);
            sb.append("{\"id\":").append(h.id());
            sb.append(",\"partition\":").append(h.partition() != null ? "\"" + esc(h.partition()) + "\"" : "null");
            sb.append(",\"action\":\"").append(esc(h.action())).append('"');
            sb.append(",\"detail\":").append(h.detail() != null ? "\"" + esc(h.detail()) + "\"" : "null");
            sb.append(",\"occurredAt\":\"").append(h.occurredAt()).append("\"}");
        }
        sb.append(']');
        return sb.toString();
    }

    private static String replaysJson(List<ReplayStatus> replays) {
        StringBuilder sb = new StringBuilder(replays.size() * 180 + 8);
        sb.append('[');
        for (int i = 0; i < replays.size(); i++) {
            if (i > 0) sb.append(',');
            ReplayStatus r = replays.get(i);
            sb.append("{\"id\":\"").append(esc(r.id())).append('"');
            sb.append(",\"partition\":\"").append(esc(r.partition())).append('"');
            sb.append(",\"state\":\"").append(r.state()).append('"');
            sb.append(",\"from\":\"").append(esc(r.fromCursor())).append('"');
            sb.append(",\"to\":\"").append(esc(r.toCursor())).append('"');
            sb.append(",\"cursor\":\"").append(esc(r.currentCursor())).append('"');
            sb.append(",\"replayed\":").append(r.itemsReplayed());
            sb.append(",\"createdAt\":\"").append(r.createdAt()).append('"');
            sb.append(",\"finishedAt\":").append(r.finishedAt() != null ? "\"" + r.finishedAt() + "\"" : "null");
            sb.append('}');
        }
        sb.append(']');
        return sb.toString();
    }

    private static String deadLettersJson(List<DeadLetter> letters) {
        StringBuilder sb = new StringBuilder(letters.size() * 160 + 8);
        sb.append('[');
        for (int i = 0; i < letters.size(); i++) {
            if (i > 0) sb.append(',');
            DeadLetter d = letters.get(i);
            sb.append("{\"id\":").append(d.id());
            sb.append(",\"partition\":\"").append(esc(d.partition())).append('"');
            sb.append(",\"cursor\":").append(d.cursor() != null ? "\"" + esc(d.cursor()) + "\"" : "null");
            sb.append(",\"retryable\":").append(d.retryable());
            sb.append(",\"error\":\"").append(esc(d.error())).append('"');
            sb.append(",\"failedAt\":\"").append(d.failedAt()).append("\"}");
        }
        sb.append(']');
        return sb.toString();
    }

    private static String shadowDiffsJson(List<ShadowDiff> diffs) {
        StringBuilder sb = new StringBuilder(diffs.size() * 160 + 8);
        sb.append('[');
        for (int i = 0; i < diffs.size(); i++) {
            if (i > 0) sb.append(',');
            ShadowDiff d = diffs.get(i);
            sb.append("{\"id\":").append(d.id());
            sb.append(",\"baseline\":\"").append(esc(d.baselineFeed())).append('"');
            sb.append(",\"partition\":\"").append(esc(d.partition())).append('"');
            sb.append(",\"cursor\":").append(d.cursor() != null ? "\"" + esc(d.cursor()) + "\"" : "null");
            sb.append(",\"baselineHash\":\"").append(esc(d.baselineHash())).append('"');
            sb.append(",\"shadowHash\":\"").append(esc(d.shadowHash())).append('"');
            sb.append(",\"detail\":").append(d.detail() != null ? "\"" + esc(d.detail()) + "\"" : "null");
            sb.append(",\"detectedAt\":\"").append(d.detectedAt()).append("\"}");
        }
        sb.append(']');
        return sb.toString();
    }

    private static String parkedKeysJson(List<ParkedKey> parked) {
        StringBuilder sb = new StringBuilder(parked.size() * 160 + 8);
        sb.append('[');
        for (int i = 0; i < parked.size(); i++) {
            if (i > 0) sb.append(',');
            ParkedKey p = parked.get(i);
            sb.append("{\"id\":").append(p.id());
            sb.append(",\"partition\":\"").append(esc(p.partition())).append('"');
            sb.append(",\"shardKey\":\"").append(esc(p.shardKey())).append('"');
            sb.append(",\"cursor\":").append(p.cursor() != null ? "\"" + esc(p.cursor()) + "\"" : "null");
            sb.append(",\"attempts\":").append(p.attempts());
            sb.append(",\"error\":\"").append(esc(p.error())).append('"');
            sb.append(",\"parkedAt\":\"").append(p.parkedAt()).append('"');
            sb.append(",\"nextRetryAt\":\"").append(p.nextRetryAt()).append("\"}");
        }
        sb.append(']');
        return sb.toString();
    }

    private static Response json(int status, String body) {
        return new Response(status, JSON, body.getBytes(StandardCharsets.UTF_8));
    }

    private static String normalize(String path) {
        if (path.isEmpty()) return "/";
        return path.startsWith("/") ? path : "/" + path;
    }

    private static int parseInt(@Nullable String raw, int fallback) {
        if (raw == null || raw.isBlank()) return fallback;
        try {
            return Math.clamp(Integer.parseInt(raw.trim()), 1, 1_000);
        } catch (NumberFormatException e) {
            return fallback;
        }
    }

    /** A JSON string, or {@code null}. */
    private static String quoted(@Nullable Object value) {
        return value == null ? "null" : '"' + esc(value.toString()) + '"';
    }

    private static String esc(@Nullable String s) {
        if (s == null) return "";
        StringBuilder out = new StringBuilder(s.length() + 8);
        for (int i = 0; i < s.length(); i++) {
            char c = s.charAt(i);
            switch (c) {
                case '"' -> out.append("\\\"");
                case '\\' -> out.append("\\\\");
                case '\n' -> out.append("\\n");
                case '\r' -> out.append("\\r");
                case '\t' -> out.append("\\t");
                default -> {
                    if (c < 0x20) out.append(String.format("\\u%04x", (int) c));
                    else out.append(c);
                }
            }
        }
        return out.toString();
    }

    private static Response page() {
        byte[] page = Page.HTML_BYTES;
        return page != null ? new Response(200, HTML, page)
            : json(404, "{\"error\":\"Studio was built without its page, with -DskipFrontend\"}");
    }

    /** Read when somebody opens it, so that the API works without. */
    private static final class Page {
        static final byte @Nullable [] HTML_BYTES = load();

        private static byte @Nullable [] load() {
            try (InputStream in = TidemarkStudio.class.getResourceAsStream("index.html")) {
                return in == null ? null : in.readAllBytes();
            } catch (IOException e) {
                throw new UncheckedIOException("Failed to load the page of Tidemark Studio", e);
            }
        }
    }
}
