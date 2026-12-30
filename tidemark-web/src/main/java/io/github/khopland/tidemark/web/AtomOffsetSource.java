package io.github.khopland.tidemark.web;

import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.function.ToLongFunction;

import io.github.khopland.tidemark.source.Bounded;
import io.github.khopland.tidemark.source.CursorCodec;
import io.github.khopland.tidemark.source.Lag;
import io.github.khopland.tidemark.source.Page;
import io.github.khopland.tidemark.source.ReverseCursorSource;
import io.github.khopland.tidemark.source.Splittable;

import org.jspecify.annotations.Nullable;

/**
 * Reads an offset-based Atom feed where each entry's {@code <id>} maps to a monotonically increasing
 * {@code long} offset (supporting both linked-upper-offset and named-upper-offset Atom paging conventions).
 *
 * <ul>
 *   <li>{@link #withLinkedUpperOffset}: {@code GET {base}/chronological/{offset}?size={count}} forward,
 *       {@code GET {base}/atom/{offset}?size={count}} backward, and {@code GET {base}/chronological/limit} for latest/lag.</li>
 *   <li>{@link #withNamedUpperOffset}: {@code GET {base}/{offset}/newer/{count}} forward,
 *       {@code GET {base}/{offset}/older/{count}} backward, and {@code GET {base}/latest/{count}} for latest.</li>
 * </ul>
 *
 * <p>All path templates can be customized via {@link #uriResolver(UriResolver)}, {@link #limitPath(String)},
 * and {@link #latestToken(String)}.
 */
public final class AtomOffsetSource
    implements ReverseCursorSource<FeedItem, Long>, Bounded<FeedItem, Long>, Lag<Long>, Splittable<Long> {

    private static final String ACCEPT = "application/atom+xml, application/xml;q=0.9, text/xml;q=0.8, */*;q=0.5";

    /** Direction for resolving a page URI. */
    public enum Direction {
        FORWARD,
        BACKWARD
    }

    /** Builds the URI for reading {@code count} entries from {@code offset} in {@code direction}. */
    @FunctionalInterface
    public interface UriResolver {
        URI resolve(URI base, Direction direction, String offset, int count);
    }

    private final URI base;
    private final Http http;
    private final UriResolver uriResolver;
    private final ToLongFunction<String> offsetResolver;
    private final @Nullable String limitPath;
    private final @Nullable String latestToken;
    private final boolean alwaysReversed;
    private final boolean inclusiveForward;
    private final boolean notFoundAsEmpty;

    private AtomOffsetSource(
        URI base,
        Http http,
        UriResolver uriResolver,
        ToLongFunction<String> offsetResolver,
        @Nullable String limitPath,
        @Nullable String latestToken,
        boolean alwaysReversed,
        boolean inclusiveForward,
        boolean notFoundAsEmpty
    ) {
        this.base = base;
        this.http = http;
        this.uriResolver = uriResolver;
        this.offsetResolver = offsetResolver;
        this.limitPath = limitPath;
        this.latestToken = latestToken;
        this.alwaysReversed = alwaysReversed;
        this.inclusiveForward = inclusiveForward;
        this.notFoundAsEmpty = notFoundAsEmpty;
    }

    /**
     * Offset-based Atom feed with a separate upper-limit endpoint (default {@code chronological/{offset}?size={count}},
     * {@code atom/{offset}?size={count}}, and {@code chronological/limit}).
     */
    public static AtomOffsetSource withLinkedUpperOffset(String baseUrl, HttpOption... http) {
        URI base = stripTrailingSlash(URI.create(baseUrl));
        UriResolver resolver = (root, direction, offset, count) -> URI.create(
            root + "/" + (direction == Direction.FORWARD ? "chronological" : "atom") + "/" + offset + "?size=" + count);
        return new AtomOffsetSource(base, new Http(http), resolver, Long::parseLong, "chronological/limit", null, false, false, false);
    }

    /**
     * Offset-based Atom feed with a named upper endpoint (default {@code {offset}/newer/{count}},
     * {@code {offset}/older/{count}}, and {@code latest/{count}}).
     */
    public static AtomOffsetSource withNamedUpperOffset(String baseUrl, HttpOption... http) {
        URI base = stripTrailingSlash(URI.create(baseUrl));
        UriResolver resolver = (root, direction, offset, count) -> {
            if ("latest".equals(offset)) {
                return URI.create(root + "/latest/" + count);
            }
            return URI.create(root + "/" + offset + "/" + (direction == Direction.FORWARD ? "newer" : "older") + "/" + count);
        };
        return new AtomOffsetSource(base, new Http(http), resolver, Long::parseLong, null, "latest", false, false, false);
    }

    public AtomOffsetSource uriResolver(UriResolver uriResolver) {
        return new AtomOffsetSource(base, http, Objects.requireNonNull(uriResolver, "uriResolver"), offsetResolver,
            limitPath, latestToken, alwaysReversed, inclusiveForward, notFoundAsEmpty);
    }

    public AtomOffsetSource offsetResolver(ToLongFunction<String> offsetResolver) {
        return new AtomOffsetSource(base, http, uriResolver, Objects.requireNonNull(offsetResolver, "offsetResolver"),
            limitPath, latestToken, alwaysReversed, inclusiveForward, notFoundAsEmpty);
    }

    public AtomOffsetSource limitPath(String limitPath) {
        return new AtomOffsetSource(base, http, uriResolver, offsetResolver, Objects.requireNonNull(limitPath, "limitPath"),
            latestToken, alwaysReversed, inclusiveForward, notFoundAsEmpty);
    }

    public AtomOffsetSource latestToken(String latestToken) {
        return new AtomOffsetSource(base, http, uriResolver, offsetResolver, limitPath,
            Objects.requireNonNull(latestToken, "latestToken"), alwaysReversed, inclusiveForward, notFoundAsEmpty);
    }

    /** Set when forward pages also return entries newest-first rather than oldest-first. */
    public AtomOffsetSource alwaysReversed() {
        return new AtomOffsetSource(base, http, uriResolver, offsetResolver, limitPath, latestToken, true, inclusiveForward, notFoundAsEmpty);
    }

    /** Set when the server treats the requested forward offset as exclusive (so {@code cursor} is sent instead of {@code cursor + 1}). */
    public AtomOffsetSource inclusiveForward() {
        return new AtomOffsetSource(base, http, uriResolver, offsetResolver, limitPath, latestToken, alwaysReversed, true, notFoundAsEmpty);
    }

    /** Treats HTTP {@code 404} responses as an empty page rather than failing. */
    public AtomOffsetSource notFoundAsEmpty() {
        return new AtomOffsetSource(base, http, uriResolver, offsetResolver, limitPath, latestToken, alwaysReversed, inclusiveForward, true);
    }

    @Override
    public String description() {
        return "Atom offset feed " + Http.safe(base);
    }

    @Override
    public void close() {
        http.close();
    }

    @Override
    public CursorCodec<Long> cursors() {
        return CursorCodec.number();
    }

    @Override
    public Long beginning(String partition) {
        return 0L;
    }

    @Override
    public Long latest(String partition) throws Exception {
        if (limitPath != null) {
            URI uri = URI.create(base + "/" + (limitPath.startsWith("/") ? limitPath.substring(1) : limitPath));
            Http.Answer answer = http.get(base, uri, Map.of("Accept", "text/plain, */*"), true);
            if (notFoundAsEmpty && (answer.status() == 404 || answer.status() == 204)) {
                answer.body().close();
                return 0L;
            }
            byte[] body = http.body(answer, http.maxSize, 200, 204);
            if (answer.status() == 204 || body.length == 0) {
                return 0L;
            }
            return Long.parseLong(new String(body, StandardCharsets.UTF_8).trim());
        }
        String token = Objects.requireNonNullElse(latestToken, "latest");
        FeedDocument doc = fetch(uriResolver.resolve(base, Direction.BACKWARD, token, 1));
        if (doc == null || doc.items().isEmpty()) {
            return 0L;
        }
        return offsetOf(doc.items().getFirst());
    }

    @Override
    public Page<FeedItem, Long> read(String partition, Long cursor, int max) throws Exception {
        long requestOffset = inclusiveForward ? cursor : cursor + 1;
        FeedDocument doc = fetch(uriResolver.resolve(base, Direction.FORWARD, Long.toString(requestOffset), max));
        if (doc == null || doc.items().isEmpty()) {
            return Page.empty(cursor);
        }
        List<FeedItem> ordered = alwaysReversed ? doc.items().reversed() : doc.items();
        List<FeedItem> fresh = ordered.stream().filter(item -> offsetOf(item) > cursor).toList();
        if (fresh.isEmpty()) {
            return Page.empty(cursor);
        }
        List<FeedItem> page = fresh.subList(0, Math.min(max, fresh.size()));
        long next = offsetOf(page.getLast());
        return Page.of(page, next, fresh.size() > max || ordered.size() >= max);
    }

    @Override
    public Page<FeedItem, Long> readBackward(String partition, Long cursor, @Nullable Long stopAfter, int max) throws Exception {
        long floor = stopAfter != null ? stopAfter : 0L;
        if (cursor <= floor) {
            return Page.empty(floor);
        }
        FeedDocument doc = fetch(uriResolver.resolve(base, Direction.BACKWARD, Long.toString(cursor), max));
        if (doc == null || doc.items().isEmpty()) {
            return Page.last(List.of(), floor);
        }
        List<FeedItem> newestFirst = doc.items();
        List<FeedItem> within = newestFirst.stream()
            .filter(item -> {
                long off = offsetOf(item);
                return off <= cursor && off > floor;
            })
            .toList();
        if (within.isEmpty()) {
            return Page.last(List.of(), floor);
        }
        List<FeedItem> page = within.subList(0, Math.min(max, within.size()));
        long oldest = offsetOf(page.getLast());
        long next = Math.max(floor, oldest - 1);
        boolean more = next > floor && (within.size() > max || newestFirst.size() >= max);
        return Page.of(page, next, more);
    }

    @Override
    public Long after(String partition, FeedItem entry) {
        return offsetOf(entry);
    }

    @Override
    public long behind(String partition, Long cursor) throws Exception {
        return Math.max(0L, latest(partition) - cursor);
    }

    @Override
    public List<Range<Long>> split(String partition, Long from, Long to, int chunks) {
        return Splittable.splitLong(from, to, chunks);
    }

    private long offsetOf(FeedItem item) {
        return offsetResolver.applyAsLong(item.id());
    }

    private @Nullable FeedDocument fetch(URI uri) throws Exception {
        return http.documentOrNull(base, uri, ACCEPT, notFoundAsEmpty, XmlFeeds::parse);
    }

    private static URI stripTrailingSlash(URI uri) {
        String s = uri.toString();
        return s.endsWith("/") ? URI.create(s.substring(0, s.length() - 1)) : uri;
    }
}
