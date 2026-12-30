package io.github.khopland.tidemark.web;

import java.net.URI;
import java.net.URLDecoder;
import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

import io.github.khopland.tidemark.source.Bounded;
import io.github.khopland.tidemark.source.CursorCodec;
import io.github.khopland.tidemark.source.Page;
import io.github.khopland.tidemark.source.ReverseCursorSource;

import org.jspecify.annotations.Nullable;

/**
 * Reads an Atom Hopper feed ({@code ?marker={id}&direction=forward|backward&limit={size}}),
 * supporting both forward and backward reading, {@link io.github.khopland.tidemark.source.SeeksToLatest},
 * and {@link Bounded} replays/dead-letter retries.
 *
 * <p>Entries in Atom Hopper documents are ordered newest-first; forward reads reverse each page to
 * oldest-first and follow {@code direction=forward&marker={newestId}}, while backward reads walk
 * newest-first via {@code direction=backward} and {@code <link rel="next">} markers.
 */
public final class AtomHopperSource implements ReverseCursorSource<FeedItem, String>, Bounded<FeedItem, String> {

    private static final String ACCEPT = "application/atom+xml, application/xml;q=0.9, text/xml;q=0.8, */*;q=0.5";
    /** Internal prefix used in backward cursors to mark "strictly older than <marker>" (matching Atom Hopper's marker semantics). */
    private static final String BACKWARD_EXCLUSIVE_PREFIX = "<";
    private static final int ORDER_CACHE_SIZE = 10_000;

    private final URI endpoint;
    private final Http http;
    private final boolean notFoundAsEmpty;
    private final int maxWalkPages;
    private final Map<String, Long> seenOrder = new LinkedHashMap<>(256, 0.75f, true) {
        @Override
        protected boolean removeEldestEntry(Map.Entry<String, Long> eldest) {
            return size() > ORDER_CACHE_SIZE;
        }
    };
    private long nextOrder = 1L;

    private AtomHopperSource(URI endpoint, Http http, boolean notFoundAsEmpty, int maxWalkPages) {
        this.endpoint = endpoint;
        this.http = http;
        this.notFoundAsEmpty = notFoundAsEmpty;
        this.maxWalkPages = maxWalkPages;
    }

    /** Creates an Atom Hopper source for {@code endpoint} (for example {@code https://host/atom/path/prefix/}). */
    public static AtomHopperSource of(String endpoint, HttpOption... http) {
        return new AtomHopperSource(URI.create(endpoint), new Http(http), false, 1_000);
    }

    /** Treats HTTP {@code 404} responses as an empty feed rather than failing. */
    public AtomHopperSource notFoundAsEmpty() {
        return new AtomHopperSource(endpoint, http, true, maxWalkPages);
    }

    @Override
    public String description() {
        return "Atom Hopper " + Http.safe(endpoint);
    }

    @Override
    public void close() {
        http.close();
    }

    @Override
    public CursorCodec<String> cursors() {
        return CursorCodec.text();
    }

    @Override
    public String beginning(String partition) {
        return "";
    }

    @Override
    public String latest(String partition) throws Exception {
        FeedDocument head = fetch(null, "backward", 1);
        if (head == null || head.items().isEmpty()) {
            return "";
        }
        FeedItem newest = head.items().getFirst();
        record(List.of(newest));
        return newest.id();
    }

    @Override
    public Page<FeedItem, String> read(String partition, String cursor, int max) throws Exception {
        if (cursor.isEmpty()) {
            FeedDocument head = fetch(null, "backward", max);
            if (head == null || head.items().isEmpty()) {
                return Page.empty("");
            }
            URI lastLink = head.links().get("last");
            FeedDocument oldestDoc = head;
            boolean fromLastLink = false;
            if (lastLink != null) {
                String lastMarker = extractMarker(lastLink);
                if (lastMarker != null) {
                    FeedDocument fetched = fetch(lastMarker, "backward", max);
                    if (fetched != null && !fetched.items().isEmpty()) {
                        oldestDoc = fetched;
                        fromLastLink = true;
                    }
                }
            }
            List<FeedItem> oldestFirst = oldestDoc.items().reversed();
            record(oldestFirst);
            List<FeedItem> page = oldestFirst.subList(0, Math.min(max, oldestFirst.size()));
            boolean more = oldestFirst.size() > max || fromLastLink || oldestDoc.links().containsKey("previous");
            return Page.of(page, page.getLast().id(), more);
        }
        String marker = stripPrefix(cursor);
        FeedDocument doc = fetch(marker, "forward", max);
        if (doc == null || doc.items().isEmpty()) {
            return Page.empty(cursor);
        }
        List<FeedItem> oldestFirst = doc.items().reversed().stream()
            .filter(item -> !item.id().equals(marker))
            .toList();
        if (oldestFirst.isEmpty()) {
            return Page.empty(cursor);
        }
        record(oldestFirst);
        List<FeedItem> page = oldestFirst.subList(0, Math.min(max, oldestFirst.size()));
        boolean more = oldestFirst.size() > max || doc.items().size() >= max || doc.links().containsKey("previous");
        return Page.of(page, page.getLast().id(), more);
    }

    @Override
    public Page<FeedItem, String> readBackward(String partition, String cursor, @Nullable String stopAfter, int max)
            throws Exception {
        if (cursor.isEmpty() || cursor.equals(stopAfter)) {
            return Page.empty(cursor);
        }
        String stopId = stopAfter == null || stopAfter.isEmpty() ? null : stripPrefix(stopAfter);
        FeedDocument doc;
        List<FeedItem> newestFirst;
        if (cursor.startsWith(BACKWARD_EXCLUSIVE_PREFIX)) {
            String marker = cursor.substring(BACKWARD_EXCLUSIVE_PREFIX.length());
            doc = fetch(marker, "backward", max);
            if (doc == null || doc.items().isEmpty()) {
                return Page.last(List.of(), stopAfter != null ? stopAfter : "");
            }
            newestFirst = doc.items().stream().filter(i -> !i.id().equals(marker)).toList();
        } else {
            // Inclusive of cursor: locate the page containing cursor starting from head.
            doc = findContaining(cursor, max);
            if (doc == null || doc.items().isEmpty()) {
                return Page.last(List.of(), stopAfter != null ? stopAfter : "");
            }
            int idx = indexOf(doc.items(), cursor);
            newestFirst = idx >= 0 ? doc.items().subList(idx, doc.items().size()) : doc.items();
        }
        record(newestFirst.reversed());
        int stopIdx = stopId == null ? -1 : indexOf(newestFirst, stopId);
        List<FeedItem> bounded = stopIdx >= 0 ? newestFirst.subList(0, stopIdx) : newestFirst;
        if (bounded.size() > max) {
            List<FeedItem> page = bounded.subList(0, max);
            return Page.more(page, BACKWARD_EXCLUSIVE_PREFIX + page.getLast().id());
        }
        if (stopIdx >= 0) {
            return Page.last(bounded, stopAfter != null ? stopAfter : "");
        }
        URI olderLink = doc.links().get("next");
        String olderMarker = olderLink != null ? extractMarker(olderLink) : null;
        if (olderMarker != null) {
            return Page.more(bounded, BACKWARD_EXCLUSIVE_PREFIX + olderMarker);
        }
        if (bounded.size() >= max && !bounded.isEmpty()) {
            return Page.more(bounded, BACKWARD_EXCLUSIVE_PREFIX + bounded.getLast().id());
        }
        return Page.last(bounded, stopAfter != null ? stopAfter : "");
    }

    @Override
    public String after(String partition, FeedItem entry) {
        return entry.id();
    }

    @Override
    public int compare(String partition, String left, String right) {
        if (left.equals(right)) {
            return 0;
        }
        if (left.isEmpty()) {
            return -1;
        }
        if (right.isEmpty()) {
            return 1;
        }
        String l = stripPrefix(left);
        String r = stripPrefix(right);
        synchronized (seenOrder) {
            Long lo = seenOrder.get(l);
            Long ro = seenOrder.get(r);
            if (lo != null && ro != null) {
                return Long.compare(lo, ro);
            }
        }
        return l.compareTo(r);
    }

    private @Nullable FeedDocument findContaining(String entryId, int max) throws Exception {
        FeedDocument doc = fetch(null, "backward", max);
        Set<String> visited = new HashSet<>();
        int walked = 0;
        while (doc != null && !doc.items().isEmpty() && indexOf(doc.items(), entryId) < 0 && walked < maxWalkPages) {
            URI older = doc.links().get("next");
            String marker = older != null ? extractMarker(older) : doc.items().getLast().id();
            if (marker == null || !visited.add(marker)) {
                break;
            }
            doc = fetch(marker, "backward", max);
            walked++;
        }
        return doc;
    }

    private @Nullable FeedDocument fetch(@Nullable String marker, String direction, int limit) throws Exception {
        StringBuilder uri = new StringBuilder(endpoint.toString());
        uri.append(endpoint.getRawQuery() == null ? '?' : '&');
        if (marker != null) {
            uri.append("marker=").append(URLEncoder.encode(marker, StandardCharsets.UTF_8)).append('&');
        }
        uri.append("direction=").append(direction).append("&limit=").append(limit);
        URI target = URI.create(uri.toString());
        return http.documentOrNull(endpoint, target, ACCEPT, notFoundAsEmpty, XmlFeeds::parse);
    }

    private void record(List<FeedItem> oldestToNewest) {
        synchronized (seenOrder) {
            for (FeedItem item : oldestToNewest) {
                seenOrder.putIfAbsent(item.id(), nextOrder++);
            }
        }
    }

    private static int indexOf(List<FeedItem> items, String id) {
        for (int i = 0; i < items.size(); i++) {
            if (items.get(i).id().equals(id)) {
                return i;
            }
        }
        return -1;
    }

    private static String stripPrefix(String cursor) {
        return cursor.startsWith(BACKWARD_EXCLUSIVE_PREFIX) ? cursor.substring(BACKWARD_EXCLUSIVE_PREFIX.length()) : cursor;
    }

    static @Nullable String extractMarker(URI uri) {
        String query = uri.getRawQuery();
        if (query == null) {
            return null;
        }
        for (String param : query.split("&", -1)) {
            int eq = param.indexOf('=');
            if (eq > 0 && "marker".equals(param.substring(0, eq))) {
                String value = URLDecoder.decode(param.substring(eq + 1), StandardCharsets.UTF_8);
                return value.isEmpty() ? null : value;
            }
        }
        return null;
    }
}
