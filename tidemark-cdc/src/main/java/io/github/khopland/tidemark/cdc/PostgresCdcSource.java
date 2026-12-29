package io.github.khopland.tidemark.cdc;

import java.lang.reflect.Method;
import java.nio.ByteBuffer;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.Properties;
import java.util.concurrent.TimeUnit;
import java.util.regex.Pattern;

import io.github.khopland.tidemark.source.Bounded;
import io.github.khopland.tidemark.source.CursorCodec;
import io.github.khopland.tidemark.source.CursorSource;
import io.github.khopland.tidemark.source.Page;

import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Native PostgreSQL logical replication ({@code pgoutput}) {@link CursorSource} that streams
 * {@link ChangeEvent}s ({@code INSERT}, {@code UPDATE}, {@code DELETE}, {@code TRUNCATE}) with
 * Postgres {@link Lsn} as the durable cursor.
 *
 * <p>Because Tidemark's {@code Dispatcher} holds a distributed lease on the feed partition, only
 * one node streams from the replication slot at a time; if that node crashes, another acquires the
 * lease and resumes from the last committed LSN.
 *
 * <p>Requires {@code wal_level = logical} on PostgreSQL and a publication (e.g.
 * {@code CREATE PUBLICATION tidemark_pub FOR TABLE shop.orders}).
 */
public final class PostgresCdcSource implements CursorSource<ChangeEvent, Lsn>, Bounded<ChangeEvent, Lsn> {

    private static final Pattern IDENT = Pattern.compile("[a-z_][a-z0-9_]{0,62}");
    private static final Logger log = LoggerFactory.getLogger(PostgresCdcSource.class);

    private final String jdbcUrl;
    private final String user;
    private final String password;
    private final String slotName;
    private final String publicationName;
    private final boolean autoCreateSlot;
    private final Duration batchTimeout;

    private final PgOutputDecoder decoder = new PgOutputDecoder();
    private @Nullable Connection replConnection;
    private @Nullable Object replStream;
    private @Nullable Lsn streamStart;

    private PostgresCdcSource(
        String jdbcUrl, String user, String password, String slotName, String publicationName,
        boolean autoCreateSlot, Duration batchTimeout
    ) {
        this.jdbcUrl = Objects.requireNonNull(jdbcUrl, "jdbcUrl");
        this.user = Objects.requireNonNull(user, "user");
        this.password = Objects.requireNonNull(password, "password");
        this.slotName = checkIdent(slotName, "slotName");
        this.publicationName = checkIdent(publicationName, "publicationName");
        this.autoCreateSlot = autoCreateSlot;
        this.batchTimeout = Objects.requireNonNull(batchTimeout, "batchTimeout");
    }

    /** Creates a logical replication source reading from {@code slotName} and {@code publicationName}. */
    public static PostgresCdcSource of(String jdbcUrl, String user, String password, String slotName, String publicationName) {
        return new PostgresCdcSource(jdbcUrl, user, password, slotName, publicationName, true, Duration.ofMillis(200));
    }

    public PostgresCdcSource autoCreateSlot(boolean autoCreateSlot) {
        return new PostgresCdcSource(jdbcUrl, user, password, slotName, publicationName, autoCreateSlot, batchTimeout);
    }

    public PostgresCdcSource batchTimeout(Duration batchTimeout) {
        if (batchTimeout.isNegative()) {
            throw new IllegalArgumentException("batchTimeout must be >= 0, not " + batchTimeout);
        }
        return new PostgresCdcSource(jdbcUrl, user, password, slotName, publicationName, autoCreateSlot, batchTimeout);
    }

    @Override
    public CursorCodec<Lsn> cursors() {
        return Lsn.CODEC;
    }

    @Override
    public Lsn beginning(String partition) {
        return Lsn.ZERO;
    }

    @Override
    public Lsn after(String partition, ChangeEvent entry) {
        return entry.lsn();
    }

    @Override
    public int compare(String partition, Lsn a, Lsn b) {
        return a.compareTo(b);
    }

    @Override
    public synchronized Page<ChangeEvent, Lsn> read(String partition, Lsn cursor, int max) throws Exception {
        ensureStream(cursor);
        Object stream = Objects.requireNonNull(replStream, "replStream");
        Method readPending = stream.getClass().getMethod("readPending");
        Method getLastReceiveLSN = stream.getClass().getMethod("getLastReceiveLSN");
        Method setAppliedLSN = stream.getClass().getMethod("setAppliedLSN", Class.forName("org.postgresql.replication.LogSequenceNumber"));
        Method setFlushedLSN = stream.getClass().getMethod("setFlushedLSN", Class.forName("org.postgresql.replication.LogSequenceNumber"));

        List<ChangeEvent> events = new ArrayList<>(Math.min(max, 128));
        Lsn lastLsn = cursor;
        long deadline = System.nanoTime() + batchTimeout.toNanos();
        while (events.size() < max) {
            ByteBuffer buf = (ByteBuffer) readPending.invoke(stream);
            if (buf == null) {
                if (!events.isEmpty() || System.nanoTime() >= deadline) {
                    break;
                }
                Thread.sleep(10);
                continue;
            }
            Object pgLsn = getLastReceiveLSN.invoke(stream);
            Lsn msgLsn = fromPgLsn(pgLsn);
            ChangeEvent event = decoder.decode(buf, msgLsn);
            if (msgLsn.compareTo(lastLsn) > 0) {
                lastLsn = msgLsn;
            }
            if (event != null && event.lsn().compareTo(cursor) > 0) {
                events.add(event);
            }
        }
        if (lastLsn.compareTo(cursor) > 0) {
            Object pgLsn = toPgLsn(lastLsn);
            setAppliedLSN.invoke(stream, pgLsn);
            setFlushedLSN.invoke(stream, pgLsn);
        }
        return new Page<>(events, lastLsn, events.size() >= max);
    }

    private void ensureStream(Lsn from) throws Exception {
        if (replStream != null && replConnection != null && !replConnection.isClosed()
            && streamStart != null && from.compareTo(streamStart) >= 0) {
            return;
        }
        closeStreamQuietly();
        Properties props = new Properties();
        props.setProperty("user", user);
        props.setProperty("password", password);
        props.setProperty("assumeMinServerVersion", "15.0");
        props.setProperty("replication", "database");
        props.setProperty("preferQueryMode", "simple");
        Connection conn = DriverManager.getConnection(jdbcUrl, props);
        replConnection = conn;

        Class<?> pgConnClass = Class.forName("org.postgresql.PGConnection");
        Object pgConn = conn.unwrap(pgConnClass);
        Object replApi = pgConnClass.getMethod("getReplicationAPI").invoke(pgConn);

        if (autoCreateSlot) {
            createSlotIfMissing(replApi);
        }

        Object builder = replApi.getClass().getMethod("replicationStream").invoke(replApi);
        Object logical = builder.getClass().getMethod("logical").invoke(builder);
        logical = logical.getClass().getMethod("withSlotName", String.class).invoke(logical, slotName);
        if (from.value() != 0L) {
            Class<?> lsnClass = Class.forName("org.postgresql.replication.LogSequenceNumber");
            logical = logical.getClass().getMethod("withStartPosition", lsnClass).invoke(logical, toPgLsn(from));
        }
        logical = logical.getClass().getMethod("withSlotOption", String.class, String.class).invoke(logical, "proto_version", "1");
        logical = logical.getClass().getMethod("withSlotOption", String.class, String.class).invoke(logical, "publication_names", publicationName);
        logical = logical.getClass().getMethod("withStatusInterval", int.class, TimeUnit.class).invoke(logical, 10, TimeUnit.SECONDS);
        replStream = logical.getClass().getMethod("start").invoke(logical);
        streamStart = from;
    }

    private void createSlotIfMissing(Object replApi) {
        try {
            Object creator = replApi.getClass().getMethod("createReplicationSlot").invoke(replApi);
            Object logical = creator.getClass().getMethod("logical").invoke(creator);
            logical = logical.getClass().getMethod("withSlotName", String.class).invoke(logical, slotName);
            logical = logical.getClass().getMethod("withOutputPlugin", String.class).invoke(logical, "pgoutput");
            logical.getClass().getMethod("make").invoke(logical);
            log.info("Created logical replication slot '{}' (pgoutput)", slotName);
        } catch (Exception e) {
            // Slot already exists (SQLState 42710) or created concurrently
            log.debug("Create replication slot '{}' skipped: {}", slotName, e.getMessage());
        }
    }

    private static Object toPgLsn(Lsn lsn) throws Exception {
        Class<?> lsnClass = Class.forName("org.postgresql.replication.LogSequenceNumber");
        return lsnClass.getMethod("valueOf", long.class).invoke(null, lsn.value());
    }

    private static Lsn fromPgLsn(@Nullable Object pgLsn) throws Exception {
        if (pgLsn == null) {
            return Lsn.ZERO;
        }
        long val = (Long) pgLsn.getClass().getMethod("asLong").invoke(pgLsn);
        return new Lsn(val);
    }

    private void closeStreamQuietly() {
        Object stream = replStream;
        replStream = null;
        streamStart = null;
        if (stream != null) {
            try {
                stream.getClass().getMethod("close").invoke(stream);
            } catch (Exception e) {
                log.debug("Failed to close replication stream for slot '{}'", slotName, e);
            }
        }
        Connection conn = replConnection;
        replConnection = null;
        if (conn != null) {
            try {
                conn.close();
            } catch (SQLException e) {
                log.debug("Failed to close replication connection for slot '{}'", slotName, e);
            }
        }
    }

    @Override
    public synchronized void close() {
        closeStreamQuietly();
    }

    @Override
    public String description() {
        return "PostgresCdcSource[slot=" + slotName + ", publication=" + publicationName + "]";
    }

    private static String checkIdent(String name, String field) {
        Objects.requireNonNull(name, field);
        if (!IDENT.matcher(name).matches()) {
            throw new IllegalArgumentException(field + " must match " + IDENT + ", not '" + name + "'");
        }
        return name;
    }
}
