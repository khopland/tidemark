package io.github.khopland.tidemark.cdc;

import java.util.Objects;

import io.github.khopland.tidemark.source.CursorCodec;

/**
 * Composite cursor for {@link PostgresCdcSource} supporting both a consistent initial table
 * snapshot ({@link Snapshot}) and continuous {@code pgoutput} WAL streaming ({@link Streaming}).
 */
public sealed interface CdcCursor extends Comparable<CdcCursor> {

    /** Initial snapshot position: reading {@code tableIndex} at row {@code offset} as of {@code snapshotLsn}. */
    record Snapshot(Lsn snapshotLsn, int tableIndex, long offset) implements CdcCursor {
        public Snapshot {
            Objects.requireNonNull(snapshotLsn, "snapshotLsn");
            if (tableIndex < 0) {
                throw new IllegalArgumentException("tableIndex must be >= 0, not " + tableIndex);
            }
            if (offset < 0) {
                throw new IllegalArgumentException("offset must be >= 0, not " + offset);
            }
        }
    }

    /** Live logical replication position at Postgres WAL {@code lsn}. */
    record Streaming(Lsn lsn) implements CdcCursor {
        public Streaming {
            Objects.requireNonNull(lsn, "lsn");
        }
    }

    static CdcCursor beginningStream() {
        return new Streaming(Lsn.ZERO);
    }

    CursorCodec<CdcCursor> CODEC = new CursorCodec<>() {
        @Override
        public String encode(CdcCursor cursor) {
            return switch (cursor) {
                case Snapshot s -> "S:" + s.snapshotLsn().format() + ":" + s.tableIndex() + ":" + s.offset();
                case Streaming st -> "L:" + st.lsn().format();
            };
        }

        @Override
        public CdcCursor decode(String text) {
            Objects.requireNonNull(text, "text");
            if (text.startsWith("L:")) {
                return new Streaming(Lsn.parse(text.substring(2)));
            }
            if (text.startsWith("S:")) {
                String[] parts = text.split(":", -1);
                if (parts.length != 4) {
                    throw new IllegalArgumentException("Invalid CDC snapshot cursor: '" + text + "'");
                }
                return new Snapshot(Lsn.parse(parts[1]), Integer.parseInt(parts[2]), Long.parseLong(parts[3]));
            }
            // Backwards compatibility with raw LSN strings
            return new Streaming(Lsn.parse(text));
        }
    };

    @Override
    default int compareTo(CdcCursor other) {
        return switch (this) {
            case Snapshot a -> switch (other) {
                case Snapshot b -> {
                    int c = Integer.compare(a.tableIndex(), b.tableIndex());
                    yield c != 0 ? c : Long.compare(a.offset(), b.offset());
                }
                case Streaming _ -> -1; // snapshot always precedes live streaming
            };
            case Streaming a -> switch (other) {
                case Snapshot _ -> 1;
                case Streaming b -> a.lsn().compareTo(b.lsn());
            };
        };
    }
}
