package io.github.khopland.tidemark.test;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

import io.github.khopland.tidemark.source.CursorSource;
import io.github.khopland.tidemark.web.AtomHopperSource;
import io.github.khopland.tidemark.web.AtomOffsetSource;
import io.github.khopland.tidemark.web.FeedItem;

import com.sun.net.httpserver.HttpServer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Nested;

/** Runs {@link CursorSourceTck} against {@link AtomHopperSource} and {@link AtomOffsetSource}. */
final class AtomSourcesTckTest {

    @Nested
    final class HopperTck extends CursorSourceTck<FeedItem, String> {
        private final List<String> ids = new CopyOnWriteArrayList<>();
        private HttpServer server;

        @AfterEach
        void stop() {
            if (server != null) {
                server.stop(0);
            }
        }

        @Override
        protected CursorSource<FeedItem, String> newSource() throws Exception {
            ids.clear();
            server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
            String base = "http://127.0.0.1:" + server.getAddress().getPort() + "/hopper";
            server.createContext("/hopper", exchange -> {
                String query = exchange.getRequestURI().getRawQuery();
                String marker = param(query, "marker");
                String direction = param(query, "direction");
                int limit = Integer.parseInt(param(query, "limit"));
                List<String> snapshot = new ArrayList<>(ids);
                List<String> chosen;
                boolean hasOlder = false;
                boolean hasNewer = false;
                if ("forward".equals(direction)) {
                    int idx = marker == null ? -1 : snapshot.indexOf(marker);
                    int start = idx + 1;
                    int end = Math.min(snapshot.size(), start + limit);
                    chosen = start < snapshot.size() ? snapshot.subList(start, end).reversed() : List.of();
                    hasNewer = end < snapshot.size();
                } else {
                    int end = marker == null ? snapshot.size() : Math.max(0, snapshot.indexOf(marker));
                    int start = Math.max(0, end - limit);
                    chosen = snapshot.subList(start, end).reversed();
                    hasOlder = start > 0;
                    hasNewer = end < snapshot.size();
                }
                StringBuilder xml = new StringBuilder("<?xml version=\"1.0\" encoding=\"UTF-8\"?>")
                    .append("<feed xmlns=\"http://www.w3.org/2005/Atom\"><id>urn:hopper</id>");
                if (!snapshot.isEmpty() && marker == null && "backward".equals(direction)) {
                    int lastIdx = Math.min(snapshot.size(), limit);
                    String lastMarker = lastIdx < snapshot.size() ? snapshot.get(lastIdx) : null;
                    if (lastMarker != null) {
                        xml.append("<link rel=\"last\" href=\"").append(base).append("?marker=").append(lastMarker)
                            .append("&amp;direction=backward&amp;limit=").append(limit).append("\"/>");
                    }
                }
                if (hasOlder && !chosen.isEmpty()) {
                    xml.append("<link rel=\"next\" href=\"").append(base).append("?marker=").append(chosen.getLast())
                        .append("&amp;direction=backward&amp;limit=").append(limit).append("\"/>");
                }
                if (hasNewer && !chosen.isEmpty()) {
                    xml.append("<link rel=\"previous\" href=\"").append(base).append("?marker=").append(chosen.getFirst())
                        .append("&amp;direction=forward&amp;limit=").append(limit).append("\"/>");
                }
                for (String id : chosen) {
                    xml.append("<entry><id>").append(id).append("</id><title>").append(id)
                        .append("</title><updated>2026-01-01T00:00:00Z</updated></entry>");
                }
                xml.append("</feed>");
                byte[] body = xml.toString().getBytes(StandardCharsets.UTF_8);
                exchange.getResponseHeaders().set("Content-Type", "application/atom+xml;charset=UTF-8");
                exchange.sendResponseHeaders(200, body.length);
                exchange.getResponseBody().write(body);
                exchange.close();
            });
            server.start();
            return AtomHopperSource.of(base);
        }

        @Override
        protected List<String> append(CursorSource<FeedItem, String> source, String partition, int count) {
            List<String> added = new ArrayList<>();
            for (int i = 0; i < count; i++) {
                String id = "urn:uuid:e-" + (ids.size() + 1);
                ids.add(id);
                added.add(id);
            }
            return added;
        }

        @Override
        protected String id(FeedItem entry) {
            return entry.id();
        }
    }

    @Nested
    final class LinkedOffsetTck extends CursorSourceTck<FeedItem, Long> {
        private final List<Long> offsets = new CopyOnWriteArrayList<>();
        private HttpServer server;

        @AfterEach
        void stop() {
            if (server != null) {
                server.stop(0);
            }
        }

        @Override
        protected CursorSource<FeedItem, Long> newSource() throws IOException {
            offsets.clear();
            server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
            String base = "http://127.0.0.1:" + server.getAddress().getPort() + "/offset";
            server.createContext("/offset", exchange -> {
                String path = exchange.getRequestURI().getPath();
                String query = exchange.getRequestURI().getRawQuery();
                if (path.endsWith("/chronological/limit")) {
                    byte[] body = Long.toString(offsets.isEmpty() ? 0L : offsets.getLast()).getBytes(StandardCharsets.UTF_8);
                    exchange.getResponseHeaders().set("Content-Type", "text/plain");
                    exchange.sendResponseHeaders(200, body.length);
                    exchange.getResponseBody().write(body);
                    exchange.close();
                    return;
                }
                int size = Integer.parseInt(param(query, "size"));
                long offset = Long.parseLong(path.substring(path.lastIndexOf('/') + 1));
                List<Long> slice;
                if (path.contains("/chronological/")) {
                    slice = offsets.stream().filter(o -> o >= offset).limit(size).toList();
                } else {
                    List<Long> upTo = offsets.stream().filter(o -> o <= offset).toList();
                    int start = Math.max(0, upTo.size() - size);
                    slice = upTo.subList(start, upTo.size()).reversed();
                }
                StringBuilder xml = new StringBuilder("<?xml version=\"1.0\" encoding=\"UTF-8\"?>")
                    .append("<feed xmlns=\"http://www.w3.org/2005/Atom\"><id>urn:offset</id>");
                for (Long o : slice) {
                    xml.append("<entry><id>").append(o).append("</id><title>e-").append(o)
                        .append("</title><updated>2026-01-01T00:00:00Z</updated></entry>");
                }
                xml.append("</feed>");
                byte[] body = xml.toString().getBytes(StandardCharsets.UTF_8);
                exchange.getResponseHeaders().set("Content-Type", "application/atom+xml;charset=UTF-8");
                exchange.sendResponseHeaders(200, body.length);
                exchange.getResponseBody().write(body);
                exchange.close();
            });
            server.start();
            return AtomOffsetSource.withLinkedUpperOffset(base);
        }

        @Override
        protected List<String> append(CursorSource<FeedItem, Long> source, String partition, int count) {
            List<String> added = new ArrayList<>();
            for (int i = 0; i < count; i++) {
                long next = offsets.size() + 1L;
                offsets.add(next);
                added.add(Long.toString(next));
            }
            return added;
        }

        @Override
        protected String id(FeedItem entry) {
            return entry.id();
        }
    }

    private static String param(String query, String key) {
        if (query == null) {
            return null;
        }
        for (String pair : query.split("&")) {
            int eq = pair.indexOf('=');
            if (eq > 0 && key.equals(pair.substring(0, eq))) {
                return URLDecoder.decode(pair.substring(eq + 1), StandardCharsets.UTF_8);
            }
        }
        return null;
    }
}
