package io.github.khopland.tidemark.cdc;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import org.jspecify.annotations.Nullable;

/**
 * Pure-Java binary decoder for the PostgreSQL {@code pgoutput} logical replication protocol v1
 * ({@code Begin}, {@code Relation}, {@code Insert}, {@code Update}, {@code Delete}, {@code Truncate},
 * {@code Commit}).
 */
final class PgOutputDecoder {

    /** Postgres epoch: 2000-01-01T00:00:00Z in Unix epoch microseconds. */
    private static final long PG_EPOCH_MICROS = 946_684_800_000_000L;

    private record Relation(int oid, String schema, String table, List<String> columns) {}

    private final Map<Integer, Relation> relations = new HashMap<>();
    private @Nullable Instant txCommitTime;
    private Lsn txFinalLsn = Lsn.ZERO;

    /**
     * Decodes a single {@code pgoutput} message frame, returning a {@link ChangeEvent} for
     * data-change messages ({@code I}, {@code U}, {@code D}, {@code T}) or {@code null} for
     * metadata messages ({@code B}, {@code R}, {@code C}, etc.).
     */
    @Nullable ChangeEvent decode(ByteBuffer buf, Lsn messageLsn) {
        if (!buf.hasRemaining()) {
            return null;
        }
        byte tag = buf.get();
        return switch (tag) {
            case 'B' -> {
                txFinalLsn = new Lsn(buf.getLong());
                txCommitTime = pgTimestamp(buf.getLong());
                buf.getInt(); // xid
                yield null;
            }
            case 'C' -> {
                buf.get(); // flags
                buf.getLong(); // commit lsn
                txFinalLsn = new Lsn(buf.getLong()); // end lsn
                txCommitTime = pgTimestamp(buf.getLong());
                yield null;
            }
            case 'R' -> {
                int oid = buf.getInt();
                String schema = readCString(buf);
                String table = readCString(buf);
                buf.get(); // replica identity
                int colCount = Short.toUnsignedInt(buf.getShort());
                List<String> columns = new ArrayList<>(colCount);
                for (int i = 0; i < colCount; i++) {
                    buf.get(); // flags
                    columns.add(readCString(buf));
                    buf.getInt(); // type oid
                    buf.getInt(); // type modifier
                }
                relations.put(oid, new Relation(oid, schema.isEmpty() ? "public" : schema, table, List.copyOf(columns)));
                yield null;
            }
            case 'I' -> {
                Relation rel = requireRelation(buf.getInt());
                byte tupleTag = buf.get(); // 'N'
                if (tupleTag != 'N') {
                    throw new IllegalStateException("Expected 'N' tuple tag in pgoutput Insert, got " + (char) tupleTag);
                }
                Map<String, @Nullable String> after = readTuple(buf, rel);
                yield new ChangeEvent.Insert(effectiveLsn(messageLsn), rel.schema(), rel.table(), after, txCommitTime);
            }
            case 'U' -> {
                Relation rel = requireRelation(buf.getInt());
                byte nextTag = buf.get();
                Map<String, @Nullable String> before = Map.of();
                if (nextTag == 'K' || nextTag == 'O') {
                    before = readTuple(buf, rel);
                    nextTag = buf.get();
                }
                if (nextTag != 'N') {
                    throw new IllegalStateException("Expected 'N' tuple tag in pgoutput Update, got " + (char) nextTag);
                }
                Map<String, @Nullable String> after = readTuple(buf, rel);
                yield new ChangeEvent.Update(effectiveLsn(messageLsn), rel.schema(), rel.table(), before, after, txCommitTime);
            }
            case 'D' -> {
                Relation rel = requireRelation(buf.getInt());
                byte tupleTag = buf.get(); // 'K' or 'O'
                if (tupleTag != 'K' && tupleTag != 'O') {
                    throw new IllegalStateException("Expected 'K' or 'O' tuple tag in pgoutput Delete, got " + (char) tupleTag);
                }
                Map<String, @Nullable String> before = readTuple(buf, rel);
                yield new ChangeEvent.Delete(effectiveLsn(messageLsn), rel.schema(), rel.table(), before, txCommitTime);
            }
            case 'T' -> {
                int relCount = buf.getInt();
                buf.get(); // options
                List<String> tables = new ArrayList<>(relCount);
                for (int i = 0; i < relCount; i++) {
                    Relation rel = requireRelation(buf.getInt());
                    tables.add(rel.schema() + "." + rel.table());
                }
                yield new ChangeEvent.Truncate(effectiveLsn(messageLsn), tables, txCommitTime);
            }
            default -> null; // Origin ('O'), Type ('Y'), Message ('M'), etc.
        };
    }

    private Lsn effectiveLsn(Lsn messageLsn) {
        return messageLsn.value() != 0L ? messageLsn : txFinalLsn;
    }

    private Relation requireRelation(int oid) {
        Relation rel = relations.get(oid);
        if (rel == null) {
            throw new IllegalStateException("pgoutput message referenced unknown relation OID " + oid);
        }
        return rel;
    }

    private static Map<String, @Nullable String> readTuple(ByteBuffer buf, Relation rel) {
        int count = Short.toUnsignedInt(buf.getShort());
        Map<String, @Nullable String> row = new LinkedHashMap<>(count);
        for (int i = 0; i < count; i++) {
            String colName = i < rel.columns().size() ? rel.columns().get(i) : "col_" + i;
            byte kind = buf.get();
            switch (kind) {
                case 'n' -> row.put(colName, null);
                case 'u' -> {
                    // unchanged TOAST value: omit
                }
                case 't' -> {
                    int len = buf.getInt();
                    byte[] bytes = new byte[len];
                    buf.get(bytes);
                    row.put(colName, new String(bytes, StandardCharsets.UTF_8));
                }
                default -> throw new IllegalStateException("Unknown pgoutput tuple column kind: " + (char) kind);
            }
        }
        return row;
    }

    private static String readCString(ByteBuffer buf) {
        int start = buf.position();
        while (buf.hasRemaining() && buf.get() != 0) {
            // advance until NUL
        }
        int len = buf.position() - start - 1;
        byte[] bytes = new byte[Math.max(0, len)];
        buf.position(start);
        buf.get(bytes);
        if (buf.hasRemaining()) {
            buf.get(); // consume NUL
        }
        return new String(bytes, StandardCharsets.UTF_8);
    }

    private static Instant pgTimestamp(long pgMicros) {
        long unixMicros = pgMicros + PG_EPOCH_MICROS;
        long seconds = Math.floorDiv(unixMicros, 1_000_000L);
        long nanos = Math.floorMod(unixMicros, 1_000_000L) * 1_000L;
        return Instant.ofEpochSecond(seconds, nanos);
    }
}
