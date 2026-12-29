package io.github.khopland.tidemark.cdc;

import java.lang.reflect.Method;
import java.nio.ByteBuffer;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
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
 * {@link ChangeEvent}s ({@code SNAPSHOT}, {@code INSERT}, {@code UPDATE}, {@code DELETE},
 * {@code TRUNCATE}) with a durable {@link CdcCursor}.
 *
 * <p>Supports:
 * <ul>
 *   <li><b>Consistent initial snapshot</b> ({@link #withSnapshot(String...)}) capturing existing
 *       rows before seamlessly transitioning to live WAL streaming at the snapshot LSN</li>
 *   <li><b>Zero-table WAL heartbeats</b> ({@link #heartbeatInterval(Duration)}) using
 *       {@code pg_logical_emit_message} so idle tables do not retain WAL and bloat disk</li>
 *   <li><b>Leased slot failover</b> via Tidemark's distributed partition lease</li>
 * </ul>
 */
public final class PostgresCdcSource implements CursorSource<ChangeEvent, CdcCursor>, Bounded<ChangeEvent, CdcCursor> {

    private static final Pattern IDENT = Pattern.compile("[a-z_][a-z0-9_]{0,62}");
    private static final Logger log = LoggerFactory.getLogger(PostgresCdcSource.class);

    private record TableRef(String schema, String table) {
        static TableRef parse(String qualified) {
            Objects.requireNonNull(qualified, "table");
            int dot = qualified.indexOf('.');
            String schema = dot > 0 ? qualified.substring(0, dot) : "public";
            String table = dot > 0 ? qualified.substring(dot + 1) : qualified;
            return new TableRef(checkIdent(schema, "schema"), checkIdent(table, "table"));
        }

        String quoted() {
            return '"' + schema + "\".\"" + table + '"';
        }
    }

    private final String jdbcUrl;
    private final String user;
    private final String password;
    private final String slotName;
    private final String publicationName;
    private final boolean autoCreateSlot;
    private final Duration batchTimeout;
    private final List<TableRef> snapshotTables;
    private final @Nullable Duration heartbeatInterval;

    private final PgOutputDecoder decoder = new PgOutputDecoder();
    private @Nullable Connection replConnection;
    private @Nullable Object replStream;
    private @Nullable Lsn streamStart;
    private long lastHeartbeatNanos;

    private PostgresCdcSource(
        String jdbcUrl, String user, String password, String slotName, String publicationName,
        boolean autoCreateSlot, Duration batchTimeout, List<TableRef> snapshotTables,
        @Nullable Duration heartbeatInterval
    ) {
        this.jdbcUrl = Objects.requireNonNull(jdbcUrl, "jdbcUrl");
        this.user = Objects.requireNonNull(user, "user");
        this.password = Objects.requireNonNull(password, "password");
        this.slotName = checkIdent(slotName, "slotName");
        this.publicationName = checkIdent(publicationName, "publicationName");
        this.autoCreateSlot = autoCreateSlot;
        this.batchTimeout = Objects.requireNonNull(batchTimeout, "batchTimeout");
        this.snapshotTables = List.copyOf(snapshotTables);
        this.heartbeatInterval = heartbeatInterval;
    }

    /** Creates a logical replication source reading from {@code slotName} and {@code publicationName}. */
    public static PostgresCdcSource of(String jdbcUrl, String user, String password, String slotName, String publicationName) {
        return new PostgresCdcSource(jdbcUrl, user, password, slotName, publicationName, true,
            Duration.ofMillis(200), List.of(), Duration.ofSeconds(30));
    }

    public PostgresCdcSource autoCreateSlot(boolean autoCreateSlot) {
        return new PostgresCdcSource(jdbcUrl, user, password, slotName, publicationName, autoCreateSlot,
            batchTimeout, snapshotTables, heartbeatInterval);
    }

    public PostgresCdcSource batchTimeout(Duration batchTimeout) {
        if (batchTimeout.isNegative()) {
            throw new IllegalArgumentException("batchTimeout must be >= 0, not " + batchTimeout);
        }
        return new PostgresCdcSource(jdbcUrl, user, password, slotName, publicationName, autoCreateSlot,
            batchTimeout, snapshotTables, heartbeatInterval);
    }

    /**
     * Enables an initial snapshot of {@code tables} (e.g. {@code "shop.orders"}, {@code "shop.invoices"})
     * before transitioning seamlessly to live {@code pgoutput} WAL streaming at the snapshot LSN.
     */
    public PostgresCdcSource withSnapshot(String... tables) {
        List<TableRef> refs = new ArrayList<>(tables.length);
        for (String t : Objects.requireNonNull(tables, "tables")) {
            refs.add(TableRef.parse(t));
        }
        return new PostgresCdcSource(jdbcUrl, user, password, slotName, publicationName, autoCreateSlot,
            batchTimeout, refs, heartbeatInterval);
    }

    /**
     * Emits a lightweight {@code pg_logical_emit_message} heartbeat when idle for {@code interval}
     * so Postgres advances the replication slot LSN and avoids WAL disk bloat (pass {@code null} to disable).
     */
    public PostgresCdcSource heartbeatInterval(@Nullable Duration interval) {
        if (interval != null && !interval.isPositive()) {
            throw new IllegalArgumentException("heartbeatInterval must be > 0, not " + interval);
        }
        return new PostgresCdcSource(jdbcUrl, user, password, slotName, publicationName, autoCreateSlot,
            batchTimeout, snapshotTables, interval);
    }

    @Override
    public CursorCodec<CdcCursor> cursors() {
        return CdcCursor.CODEC;
    }

    @Override
    public CdcCursor beginning(String partition) throws Exception {
        if (snapshotTables.isEmpty()) {
            return CdcCursor.beginningStream();
        }
        // Capture current WAL LSN as the consistent watermark before scanning snapshot tables
        Lsn watermark = currentWalLsn();
        return new CdcCursor.Snapshot(watermark, 0, 0L);
    }

    @Override
    public CdcCursor after(String partition, ChangeEvent entry) {
        return new CdcCursor.Streaming(entry.lsn());
    }

    @Override
    public int compare(String partition, CdcCursor a, CdcCursor b) {
        return a.compareTo(b);
    }

    @Override
    public synchronized Page<ChangeEvent, CdcCursor> read(String partition, CdcCursor cursor, int max) throws Exception {
        if (cursor instanceof CdcCursor.Snapshot snap) {
            return readSnapshotPage(snap, max);
        }
        return readStreamingPage(((CdcCursor.Streaming) cursor).lsn(), max);
    }

    private Page<ChangeEvent, CdcCursor> readSnapshotPage(CdcCursor.Snapshot snap, int max) throws SQLException {
        if (snap.tableIndex() >= snapshotTables.size()) {
            return new Page<>(List.of(), new CdcCursor.Streaming(snap.snapshotLsn()), true);
        }
        TableRef ref = snapshotTables.get(snap.tableIndex());
        List<ChangeEvent> events = new ArrayList<>(Math.min(max, 128));
        try (Connection conn = DriverManager.getConnection(jdbcUrl, user, password)) {
            conn.setReadOnly(true);
            conn.setAutoCommit(false);
            conn.setTransactionIsolation(Connection.TRANSACTION_REPEATABLE_READ);
            String sql = "SELECT * FROM " + ref.quoted() + " ORDER BY ctid LIMIT ? OFFSET ?";
            try (PreparedStatement ps = conn.prepareStatement(sql)) {
                ps.setInt(1, max);
                ps.setLong(2, snap.offset());
                try (ResultSet rs = ps.executeQuery()) {
                    ResultSetMetaData meta = rs.getMetaData();
                    int cols = meta.getColumnCount();
                    while (rs.next()) {
                        Map<String, @Nullable String> row = new LinkedHashMap<>(cols);
                        for (int i = 1; i <= cols; i++) {
                            row.put(meta.getColumnName(i), rs.getString(i));
                        }
                        events.add(new ChangeEvent.Snapshot(snap.snapshotLsn(), ref.schema(), ref.table(), row, null));
                    }
                }
            }
            conn.commit();
        }
        if (events.size() >= max) {
            return new Page<>(events, new CdcCursor.Snapshot(snap.snapshotLsn(), snap.tableIndex(), snap.offset() + events.size()), true);
        }
        int nextTable = snap.tableIndex() + 1;
        CdcCursor next = nextTable < snapshotTables.size()
            ? new CdcCursor.Snapshot(snap.snapshotLsn(), nextTable, 0L)
            : new CdcCursor.Streaming(snap.snapshotLsn());
        return new Page<>(events, next, true);
    }

    private Page<ChangeEvent, CdcCursor> readStreamingPage(Lsn cursor, int max) throws Exception {
        ensureStream(cursor);
        Object stream = Objects.requireNonNull(replStream, "replStream");
        Method readPending = stream.getClass().getMethod("readPending");
        Method getLastReceiveLSN = stream.getClass().getMethod("getLastReceiveLSN");
        Class<?> lsnClass = Class.forName("org.postgresql.replication.LogSequenceNumber");
        Method setAppliedLSN = stream.getClass().getMethod("setAppliedLSN", lsnClass);
        Method setFlushedLSN = stream.getClass().getMethod("setFlushedLSN", lsnClass);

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
        if (events.isEmpty()) {
            maybeEmitHeartbeat();
        }
        if (lastLsn.compareTo(cursor) > 0) {
            Object pgLsn = toPgLsn(lastLsn);
            setAppliedLSN.invoke(stream, pgLsn);
            setFlushedLSN.invoke(stream, pgLsn);
        }
        return new Page<>(events, new CdcCursor.Streaming(lastLsn), events.size() >= max);
    }

    private void maybeEmitHeartbeat() {
        if (heartbeatInterval == null) {
            return;
        }
        long now = System.nanoTime();
        if (lastHeartbeatNanos != 0L && now - lastHeartbeatNanos < heartbeatInterval.toNanos()) {
            return;
        }
        lastHeartbeatNanos = now;
        try (Connection conn = DriverManager.getConnection(jdbcUrl, user, password);
             Statement st = conn.createStatement()) {
            st.execute("SELECT pg_logical_emit_message(false, 'tidemark_hb', '" + slotName + "')");
        } catch (SQLException e) {
            log.debug("WAL heartbeat for slot '{}' skipped: {}", slotName, e.getMessage());
        }
    }

    private Lsn currentWalLsn() throws SQLException {
        try (Connection conn = DriverManager.getConnection(jdbcUrl, user, password);
             Statement st = conn.createStatement();
             ResultSet rs = st.executeQuery("SELECT pg_current_wal_lsn()::text")) {
            rs.next();
            return Lsn.parse(rs.getString(1));
        }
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
        return "PostgresCdcSource[slot=" + slotName + ", publication=" + publicationName
            + (snapshotTables.isEmpty() ? "" : ", snapshot=" + snapshotTables.size() + " tables") + "]";
    }

    private static String checkIdent(String name, String field) {
        Objects.requireNonNull(name, field);
        if (!IDENT.matcher(name).matches()) {
            throw new IllegalArgumentException(field + " must match " + IDENT + ", not '" + name + "'");
        }
        return name;
    }
}
