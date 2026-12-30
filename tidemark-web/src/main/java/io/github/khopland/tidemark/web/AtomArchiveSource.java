package io.github.khopland.tidemark.web;

import java.net.URI;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

import io.github.khopland.tidemark.source.Bounded;
import io.github.khopland.tidemark.source.CursorCodec;
import io.github.khopland.tidemark.source.Page;
import io.github.khopland.tidemark.source.ReverseCursorSource;

import org.jspecify.annotations.Nullable;

/**
 * An archived Atom feed (RFC 5005 or custom link-rel paging), read in the order of its documents and
 * of the entries in them, forward along {@code next-archive} (or custom newer rel) or backward along
 * {@code prev-archive} (or custom older rel). Unlike {@link WebFeedSource}, which goes by the entries'
 * times, it reads entries that are back-dated or have no date too.
 *
 * <p>Implements {@link ReverseCursorSource}, {@link Bounded}, and {@link io.github.khopland.tidemark.source.SeeksToLatest}.
 */
public final class AtomArchiveSource implements ReverseCursorSource<FeedItem, ArchiveCursor>, Bounded<FeedItem, ArchiveCursor> {

    private static final String ACCEPT = "application/atom+xml, application/xml;q=0.9, text/xml;q=0.8, */*;q=0.5";
    private static final int INDEX_CACHE_SIZE = 10_000;

    private record EntryPosition(URI page, int indexInPage, long pageOrder) {}

    private final URI head;
    private final @Nullable URI firstPage;
    private final Http http;
    private final boolean oldestFirst;
    private final int maxPages;
    private final @Nullable String olderRel;
    private final @Nullable String newerRel;
    private final boolean notFoundAsEmpty;

    private final Map<String, EntryPosition> knownEntries = new LinkedHashMap<>(256, 0.75f, true) {
        @Override
        protected boolean removeEldestEntry(Map.Entry<String, EntryPosition> eldest) {
            return size() > INDEX_CACHE_SIZE;
        }
    };
    private final Map<URI, Long> pageOrders = new LinkedHashMap<>(256, 0.75f, true) {
        @Override
        protected boolean removeEldestEntry(Map.Entry<URI, Long> eldest) {
            return size() > 2_000;
        }
    };
    private long nextPageOrder = 1L;

    private AtomArchiveSource(
        URI head, @Nullable URI firstPage, Http http, boolean oldestFirst, int maxPages,
        @Nullable String olderRel, @Nullable String newerRel, boolean notFoundAsEmpty
    ) {
        this.head = head;
        this.firstPage = firstPage;
        this.http = http;
        this.oldestFirst = oldestFirst;
        this.maxPages = maxPages;
        this.olderRel = olderRel;
        this.newerRel = newerRel;
        this.notFoundAsEmpty = notFoundAsEmpty;
    }

    /** @param head the address of the feed's current document */
    public static AtomArchiveSource of(String head, HttpOption... http) {
        return new AtomArchiveSource(URI.create(head), null, new Http(http), false, 10_000, null, null, false);
    }

    /** This source, whose oldest document is known. Without it, starting from the beginning walks back to find it. */
    public AtomArchiveSource firstPage(String firstPage) {
        return new AtomArchiveSource(head, URI.create(firstPage), http, oldestFirst, maxPages, olderRel, newerRel, notFoundAsEmpty);
    }

    /** This source, whose documents have their oldest entry first, rather than the newest as RFC 4287 has it. */
    public AtomArchiveSource oldestFirst() {
        return new AtomArchiveSource(head, firstPage, http, true, maxPages, olderRel, newerRel, notFoundAsEmpty);
    }

    /** This source walking back this many documents for the oldest one, or for an entry that has been archived. 10,000 unless set. */
    public AtomArchiveSource maxPages(int pages) {
        return new AtomArchiveSource(head, firstPage, http, oldestFirst, pages, olderRel, newerRel, notFoundAsEmpty);
    }

    /**
     * Overrides the Atom {@code <link rel="...">} attributes used to navigate to older and newer pages
     * (for example {@code linkRels("previous", "next")} for paged feeds where {@code previous} points to
     * older pages and {@code next} points to newer pages, opposite of RFC 5005).
     */
    public AtomArchiveSource linkRels(String olderRel, String newerRel) {
        return new AtomArchiveSource(head, firstPage, http, oldestFirst, maxPages,
            Objects.requireNonNull(olderRel, "olderRel"), Objects.requireNonNull(newerRel, "newerRel"), notFoundAsEmpty);
    }

    /** Treats HTTP {@code 404} responses as an empty feed/document rather than failing. */
    public AtomArchiveSource notFoundAsEmpty() {
        return new AtomArchiveSource(head, firstPage, http, oldestFirst, maxPages, olderRel, newerRel, true);
    }

    @Override
    public String description() {
        return "Atom archive " + Http.safe(head);
    }

    @Override
    public void close() {
        http.close();
    }

    @Override
    public CursorCodec<ArchiveCursor> cursors() {
        return ArchiveCursor.CODEC;
    }

    /** The start of {@linkplain #firstPage the first document}, or of the oldest that the others link back to. */
    @Override
    public ArchiveCursor beginning(String partition) throws Exception {
        if (firstPage != null) {
            return new ArchiveCursor(firstPage, null);
        }
        FeedDocument document = fetch(head);
        if (document == null) {
            return new ArchiveCursor(head, null);
        }
        Set<URI> visited = new HashSet<>(Set.of(head));
        for (URI older = older(document); older != null && visited.add(older); older = older(document)) {
            if (visited.size() > maxPages) {
                throw new IllegalStateException("The oldest document of " + Http.safe(head) + " is more than " + maxPages
                    + " back; set firstPage(...) or raise maxPages(...)");
            }
            FeedDocument next = fetch(older);
            if (next == null) {
                break;
            }
            document = next;
        }
        return new ArchiveCursor(document.self(), null);
    }

    /** The newest entry of the current document. */
    @Override
    public ArchiveCursor latest(String partition) throws Exception {
        FeedDocument document = fetch(head);
        if (document == null) {
            return new ArchiveCursor(head, null);
        }
        List<FeedItem> items = items(document, false);
        recordDocument(document.self(), items);
        return new ArchiveCursor(document.self(), items.isEmpty() ? null : items.getLast().id());
    }

    @Override
    public Page<FeedItem, ArchiveCursor> read(String partition, ArchiveCursor cursor, int max) throws Exception {
        FeedDocument document = find(cursor);
        if (document == null) {
            return Page.empty(cursor);
        }
        List<FeedItem> allItems = items(document, false);
        recordDocument(document.self(), allItems);
        List<FeedItem> items = allItems.subList(indexOf(allItems, cursor.entryId()) + 1, allItems.size());
        String at = cursor.entryId();
        URI newer = newer(document);
        if (items.isEmpty() && newer != null) {
            FeedDocument nextDoc = fetch(newer);
            if (nextDoc != null) {
                document = nextDoc;
                allItems = items(document, false);
                recordDocument(document.self(), allItems);
                items = allItems;
                at = null;
                newer = newer(document);
            }
        }
        List<FeedItem> page = items.subList(0, Math.min(max, items.size()));
        return Page.of(page, new ArchiveCursor(document.self(), page.isEmpty() ? at : page.getLast().id()),
            items.size() > max || newer != null);
    }

    @Override
    public Page<FeedItem, ArchiveCursor> readBackward(String partition, ArchiveCursor cursor, @Nullable ArchiveCursor stopAfter, int max)
            throws Exception {
        if (cursor.exhausted() || cursor.equals(stopAfter)) {
            return Page.empty(cursor);
        }
        FeedDocument document = find(cursor);
        if (document == null) {
            return Page.empty(cursor);
        }
        List<FeedItem> oldestToNewest = items(document, false);
        recordDocument(document.self(), oldestToNewest);
        List<FeedItem> items = items(document, true);
        int from = cursor.entryId() == null ? 0 : indexOf(items, cursor.entryId());
        int stop = stopAfter == null ? -1 : stopAfter.entryId() != null ? indexOf(items, stopAfter.entryId())
            : document.self().equals(stopAfter.page()) ? items.size() : -1;
        int end = stop < 0 ? items.size() : stop;
        items = items.subList(from < 0 ? end : Math.min(from, end), end);
        if (items.size() > max) {
            return Page.more(items.subList(0, max), new ArchiveCursor(document.self(), items.get(max).id()));
        }
        URI older = stop < 0 ? older(document) : null;
        return older != null ? Page.more(items, new ArchiveCursor(older, null))
            : Page.last(items, stopAfter != null ? stopAfter : new ArchiveCursor(document.self(), ""));
    }

    @Override
    public ArchiveCursor after(String partition, FeedItem entry) {
        synchronized (knownEntries) {
            EntryPosition pos = knownEntries.get(entry.id());
            return new ArchiveCursor(pos != null ? pos.page() : head, entry.id());
        }
    }

    @Override
    public int compare(String partition, ArchiveCursor left, ArchiveCursor right) {
        if (left.equals(right)) {
            return 0;
        }
        if (left.exhausted() != right.exhausted()) {
            return left.exhausted() ? -1 : 1;
        }
        synchronized (knownEntries) {
            if (left.page().equals(right.page())) {
                return compareWithinPage(left.entryId(), right.entryId());
            }
            Long leftOrder = pageOrders.get(left.page());
            Long rightOrder = pageOrders.get(right.page());
            if (leftOrder != null && rightOrder != null) {
                return Long.compare(leftOrder, rightOrder);
            }
            return left.page().toString().compareTo(right.page().toString());
        }
    }

    private int compareWithinPage(@Nullable String leftId, @Nullable String rightId) {
        if (Objects.equals(leftId, rightId)) {
            return 0;
        }
        if (leftId == null) {
            return -1;
        }
        if (rightId == null) {
            return 1;
        }
        EntryPosition lp = knownEntries.get(leftId);
        EntryPosition rp = knownEntries.get(rightId);
        if (lp != null && rp != null) {
            return Integer.compare(lp.indexInPage(), rp.indexInPage());
        }
        return leftId.compareTo(rightId);
    }

    private void recordDocument(URI page, List<FeedItem> oldestToNewest) {
        synchronized (knownEntries) {
            long order = pageOrders.computeIfAbsent(page, _ -> nextPageOrder++);
            for (int i = 0; i < oldestToNewest.size(); i++) {
                knownEntries.put(oldestToNewest.get(i).id(), new EntryPosition(page, i, order));
            }
        }
    }

    private @Nullable FeedDocument find(ArchiveCursor cursor) throws Exception {
        FeedDocument first = fetch(cursor.page());
        if (first == null) {
            return null;
        }
        String id = cursor.entryId();
        FeedDocument document = first;
        Set<URI> visited = new HashSet<>(Set.of(cursor.page()));
        while (id != null && indexOf(document.items(), id) < 0) {
            URI older = older(document);
            if (older == null || visited.size() > maxPages || !visited.add(older)) {
                return first;
            }
            FeedDocument olderDoc = fetch(older);
            if (olderDoc == null) {
                return first;
            }
            document = olderDoc;
        }
        return document;
    }

    private static int indexOf(List<FeedItem> items, @Nullable String id) {
        for (int i = 0; i < items.size(); i++) {
            if (items.get(i).id().equals(id)) {
                return i;
            }
        }
        return -1;
    }

    private List<FeedItem> items(FeedDocument document, boolean newestFirst) {
        return newestFirst == oldestFirst ? document.items().reversed() : document.items();
    }

    private @Nullable URI older(FeedDocument document) {
        return http.link(head, document.address(), document.older());
    }

    private @Nullable URI newer(FeedDocument document) {
        return http.link(head, document.address(), document.newer());
    }

    private @Nullable FeedDocument fetch(URI address) throws Exception {
        return http.documentOrNull(head, address, ACCEPT, notFoundAsEmpty,
            (body, uri) -> XmlFeeds.parse(body, uri, olderRel, newerRel));
    }
}
