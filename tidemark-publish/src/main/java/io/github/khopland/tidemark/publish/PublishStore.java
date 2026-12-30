package io.github.khopland.tidemark.publish;

import java.sql.Array;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import java.util.stream.Stream;

import io.github.khopland.tidemark.FeedException;

import org.jspecify.annotations.Nullable;

/** Backing store for published feed logs and events ({@code feed_log} and {@code feed_event}). */
final class PublishStore {

    static final int BATCH = 5_000;
    private static final int MIN_NUMBERED = 1_000;
    static final int NUMBER_ALL = Integer.MAX_VALUE;

    private static final PublishSql LOG_PUT = PublishSql.load("log_put");
    private static final PublishSql LOG_FIND = PublishSql.load("log_find");
    private static final PublishSql EVENT_APPEND = PublishSql.load("event_append");
    private static final PublishSql EVENT_APPEND_ALL = PublishSql.load("event_append_all");
    private static final PublishSql EVENT_LOCK = PublishSql.load("event_lock");
    private static final PublishSql EVENT_NUMBER = PublishSql.load("event_number");
    private static final PublishSql EVENTS_FORWARD = PublishSql.load("events", "order", "ASC");
    private static final PublishSql EVENTS_BACKWARD = PublishSql.load("events", "order", "DESC");
    private static final PublishSql EVENT_AT = PublishSql.load("event_at");
    private static final PublishSql EVENTS_BEHIND = PublishSql.load("events_behind");
    private static final PublishSql EVENT_TRIM = PublishSql.load("event_trim");
    private static final PublishSql PUBLISH_RESET = PublishSql.load("publish_reset");

    private final PublishDb db;

    PublishStore(PublishDb db) {
        this.db = db;
    }

    @SuppressWarnings("ArrayRecordComponent")
    record Event(long position, UUID id, @Nullable String key, String contentType, byte[] payload, Map<String, String> headers,
                 Instant appendedAt, Instant publishedAt) {}

    record Events(long trimmed, long last, Instant createdAt, List<Event> rows) {}

    Map<String, Long> ensureLogs(Collection<String> names) {
        if (names.isEmpty()) {
            return Map.of();
        }
        List<String> list = List.copyOf(names);
        return db.auto("register published feeds " + list, conn -> {
            try (PublishDb.Results results = db.run(conn, List.of(
                    db.sql(LOG_PUT).set("names", list),
                    db.sql(LOG_FIND).set("names", list)))) {
                results.skip();
                Map<String, Long> ids = new LinkedHashMap<>();
                results.list(rs -> {
                    ids.put(rs.getString("feed_name"), rs.getLong("id"));
                    return Boolean.TRUE;
                });
                return ids;
            }
        });
    }

    void append(
        @Nullable Connection conn, long log, String contentType, Map<String, String> headers, List<@Nullable String> keys, List<byte[]> payloads
    ) {
        PublishDb.Call call = (keys.size() == 1
            ? db.sql(EVENT_APPEND).set("id", UUID.randomUUID().toString()).set("key", keys.getFirst()).set("payload", payloads.getFirst())
            : db.sql(EVENT_APPEND_ALL).column("keys", keys, key -> key).column("payloads", payloads, payload -> payload))
            .set("log", log).set("content_type", contentType).set("headers", headers.isEmpty() ? null
                : headers.entrySet().stream().flatMap(header -> Stream.of(header.getKey(), header.getValue())).toList());
        if (conn == null) {
            db.auto("append to a published feed", c -> call.update(c));
            return;
        }
        try {
            call.update(conn);
        } catch (SQLException e) {
            throw new FeedException("Failed to append to a published feed", e);
        }
    }

    Events events(long log, long after, long upto, int limit, boolean newestFirst, int number) {
        List<PublishDb.Call> calls = new ArrayList<>(3);
        if (number > 0) {
            calls.add(db.sql(EVENT_LOCK).set("log", log));
            calls.add(db.sql(EVENT_NUMBER).set("log", log).set("limit", number == NUMBER_ALL ? BATCH : Math.max(MIN_NUMBERED, number)));
        }
        calls.add(db.sql(newestFirst ? EVENTS_BACKWARD : EVENTS_FORWARD).set("log", log).set("after", Math.max(0, after))
            .set("upto", upto).set("limit", limit));
        return db.auto("read a published feed", conn -> {
            while (true) {
                try (PublishDb.Results results = db.run(conn, calls)) {
                    boolean more = false;
                    if (number > 0) {
                        results.skip();
                        more = results.list(rs -> rs.getBoolean("more")).contains(true);
                    }
                    List<Event> rows = new ArrayList<>();
                    List<Events> state = results.list(rs -> {
                        long position = rs.getLong("position");
                        if (!rs.wasNull()) {
                            rows.add(new Event(position, rs.getObject("event_id", UUID.class), rs.getString("event_key"),
                                rs.getString("content_type"), rs.getBytes("payload"), headers(rs), PublishDb.time(rs, "appended_at"),
                                PublishDb.time(rs, "published_at")));
                        }
                        return new Events(rs.getLong("trimmed_position"), rs.getLong("last_position"),
                            PublishDb.time(rs, "created_at"), rows);
                    });
                    if (state.isEmpty()) {
                        throw new FeedException("The published feed has no row in feed_log");
                    }
                    if (!more || number != NUMBER_ALL) {
                        return state.getFirst();
                    }
                }
            }
        });
    }

    private static Map<String, String> headers(ResultSet rs) throws SQLException {
        Array column = rs.getArray("headers");
        if (column == null) {
            return Map.of();
        }
        String[] stored = (String[]) column.getArray();
        Map<String, String> headers = new LinkedHashMap<>();
        for (int i = 0; i + 1 < stored.length; i += 2) {
            headers.put(stored[i], stored[i + 1]);
        }
        return headers;
    }

    long positionAt(long log, Instant time) {
        return number(db.sql(EVENT_AT).set("log", log).set("time", time));
    }

    long eventsBehind(long log, long position) {
        return number(db.sql(EVENTS_BEHIND).set("log", log).set("position", position));
    }

    long trimEvents(long log, long upto, Duration retention) {
        return number(db.sql(EVENT_TRIM).set("log", log).set("limit", BATCH).set("upto", upto)
            .set("retention_us", retention.toNanos() / 1_000L));
    }

    void reset() {
        db.auto("reset published feeds", conn -> db.sql(PUBLISH_RESET).update(conn));
    }

    private long number(PublishDb.Call call) {
        return db.auto("read a published feed", conn -> Objects.requireNonNullElse(call.one(conn, rs -> rs.getLong(1)), 0L));
    }
}
