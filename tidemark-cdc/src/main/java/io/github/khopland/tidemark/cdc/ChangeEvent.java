package io.github.khopland.tidemark.cdc;

import java.time.Instant;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

import org.jspecify.annotations.Nullable;

/**
 * Typed logical-replication change event emitted by {@link PostgresCdcSource}.
 */
public sealed interface ChangeEvent {

    Lsn lsn();

    @Nullable Instant commitTime();

    /** Existing row emitted during a consistent initial table snapshot before live WAL streaming begins. */
    record Snapshot(
        Lsn lsn,
        String schema,
        String table,
        Map<String, @Nullable String> after,
        @Nullable Instant commitTime
    ) implements ChangeEvent {
        public Snapshot {
            Objects.requireNonNull(lsn, "lsn");
            Objects.requireNonNull(schema, "schema");
            Objects.requireNonNull(table, "table");
            after = Collections.unmodifiableMap(new LinkedHashMap<>(after));
        }
    }

    /** Row inserted into {@code schema.table}. */
    record Insert(
        Lsn lsn,
        String schema,
        String table,
        Map<String, @Nullable String> after,
        @Nullable Instant commitTime
    ) implements ChangeEvent {
        public Insert {
            Objects.requireNonNull(lsn, "lsn");
            Objects.requireNonNull(schema, "schema");
            Objects.requireNonNull(table, "table");
            after = Collections.unmodifiableMap(new LinkedHashMap<>(after));
        }
    }

    /** Row updated in {@code schema.table}; {@code before} is populated when REPLICA IDENTITY provides it. */
    record Update(
        Lsn lsn,
        String schema,
        String table,
        Map<String, @Nullable String> before,
        Map<String, @Nullable String> after,
        @Nullable Instant commitTime
    ) implements ChangeEvent {
        public Update {
            Objects.requireNonNull(lsn, "lsn");
            Objects.requireNonNull(schema, "schema");
            Objects.requireNonNull(table, "table");
            before = Collections.unmodifiableMap(new LinkedHashMap<>(before));
            after = Collections.unmodifiableMap(new LinkedHashMap<>(after));
        }
    }

    /** Row deleted from {@code schema.table}. */
    record Delete(
        Lsn lsn,
        String schema,
        String table,
        Map<String, @Nullable String> before,
        @Nullable Instant commitTime
    ) implements ChangeEvent {
        public Delete {
            Objects.requireNonNull(lsn, "lsn");
            Objects.requireNonNull(schema, "schema");
            Objects.requireNonNull(table, "table");
            before = Collections.unmodifiableMap(new LinkedHashMap<>(before));
        }
    }

    /** One or more tables truncated in a single transaction. */
    record Truncate(
        Lsn lsn,
        List<String> tables,
        @Nullable Instant commitTime
    ) implements ChangeEvent {
        public Truncate {
            Objects.requireNonNull(lsn, "lsn");
            tables = List.copyOf(tables);
        }
    }
}
