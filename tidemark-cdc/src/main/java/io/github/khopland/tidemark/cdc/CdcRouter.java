package io.github.khopland.tidemark.cdc;

import java.util.HashMap;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.function.Function;

import org.jspecify.annotations.Nullable;

/**
 * Typed multi-table router that maps raw {@link ChangeEvent}s from {@link PostgresCdcSource}
 * into domain events by {@code (schema, table)} and operation kind.
 *
 * <pre>{@code
 * CdcRouter<OrderDomainEvent> router = CdcRouter.<OrderDomainEvent>builder()
 *     .onSnapshot("shop", "orders", (row, e) -> new OrderCreated(row.get("id")))
 *     .onInsert("shop", "orders", (after, e) -> new OrderCreated(after.get("id")))
 *     .onUpdate("shop", "orders", (before, after, e) -> new OrderUpdated(after.get("id"), after.get("status")))
 *     .onDelete("shop", "orders", (before, e) -> new OrderDeleted(before.get("id")))
 *     .build();
 * }</pre>
 *
 * @param <T> target domain event type
 */
public final class CdcRouter<T> {

    @FunctionalInterface
    public interface RowMapper<E extends ChangeEvent, T> {
        @Nullable T map(Map<String, @Nullable String> row, E event);
    }

    @FunctionalInterface
    public interface UpdateMapper<T> {
        @Nullable T map(Map<String, @Nullable String> before, Map<String, @Nullable String> after, ChangeEvent.Update event);
    }

    private record TableKey(String schema, String table) {}

    private final Map<TableKey, RowMapper<ChangeEvent.Snapshot, T>> snapshots;
    private final Map<TableKey, RowMapper<ChangeEvent.Insert, T>> inserts;
    private final Map<TableKey, UpdateMapper<T>> updates;
    private final Map<TableKey, RowMapper<ChangeEvent.Delete, T>> deletes;
    private final @Nullable Function<ChangeEvent, @Nullable T> fallback;

    private CdcRouter(
        Map<TableKey, RowMapper<ChangeEvent.Snapshot, T>> snapshots,
        Map<TableKey, RowMapper<ChangeEvent.Insert, T>> inserts,
        Map<TableKey, UpdateMapper<T>> updates,
        Map<TableKey, RowMapper<ChangeEvent.Delete, T>> deletes,
        @Nullable Function<ChangeEvent, @Nullable T> fallback
    ) {
        this.snapshots = Map.copyOf(snapshots);
        this.inserts = Map.copyOf(inserts);
        this.updates = Map.copyOf(updates);
        this.deletes = Map.copyOf(deletes);
        this.fallback = fallback;
    }

    public static <T> Builder<T> builder() {
        return new Builder<>();
    }

    /** Routes {@code event} to the matching table/operation mapper, or empty if unmapped. */
    public Optional<T> route(ChangeEvent event) {
        Objects.requireNonNull(event, "event");
        T mapped = switch (event) {
            case ChangeEvent.Snapshot s -> {
                var fn = snapshots.get(new TableKey(s.schema(), s.table()));
                yield fn != null ? fn.map(s.after(), s) : fallback != null ? fallback.apply(s) : null;
            }
            case ChangeEvent.Insert i -> {
                var fn = inserts.get(new TableKey(i.schema(), i.table()));
                yield fn != null ? fn.map(i.after(), i) : fallback != null ? fallback.apply(i) : null;
            }
            case ChangeEvent.Update u -> {
                var fn = updates.get(new TableKey(u.schema(), u.table()));
                yield fn != null ? fn.map(u.before(), u.after(), u) : fallback != null ? fallback.apply(u) : null;
            }
            case ChangeEvent.Delete d -> {
                var fn = deletes.get(new TableKey(d.schema(), d.table()));
                yield fn != null ? fn.map(d.before(), d) : fallback != null ? fallback.apply(d) : null;
            }
            case ChangeEvent.Truncate t -> fallback != null ? fallback.apply(t) : null;
        };
        return Optional.ofNullable(mapped);
    }

    public static final class Builder<T> {
        private final Map<TableKey, RowMapper<ChangeEvent.Snapshot, T>> snapshots = new HashMap<>();
        private final Map<TableKey, RowMapper<ChangeEvent.Insert, T>> inserts = new HashMap<>();
        private final Map<TableKey, UpdateMapper<T>> updates = new HashMap<>();
        private final Map<TableKey, RowMapper<ChangeEvent.Delete, T>> deletes = new HashMap<>();
        private @Nullable Function<ChangeEvent, @Nullable T> fallback;

        private Builder() {}

        public Builder<T> onSnapshot(String schema, String table, RowMapper<ChangeEvent.Snapshot, T> mapper) {
            snapshots.put(new TableKey(Objects.requireNonNull(schema), Objects.requireNonNull(table)), Objects.requireNonNull(mapper));
            return this;
        }

        public Builder<T> onInsert(String schema, String table, RowMapper<ChangeEvent.Insert, T> mapper) {
            inserts.put(new TableKey(Objects.requireNonNull(schema), Objects.requireNonNull(table)), Objects.requireNonNull(mapper));
            return this;
        }

        public Builder<T> onUpdate(String schema, String table, UpdateMapper<T> mapper) {
            updates.put(new TableKey(Objects.requireNonNull(schema), Objects.requireNonNull(table)), Objects.requireNonNull(mapper));
            return this;
        }

        public Builder<T> onDelete(String schema, String table, RowMapper<ChangeEvent.Delete, T> mapper) {
            deletes.put(new TableKey(Objects.requireNonNull(schema), Objects.requireNonNull(table)), Objects.requireNonNull(mapper));
            return this;
        }

        public Builder<T> fallback(Function<ChangeEvent, @Nullable T> fallback) {
            this.fallback = Objects.requireNonNull(fallback, "fallback");
            return this;
        }

        public CdcRouter<T> build() {
            return new CdcRouter<>(snapshots, inserts, updates, deletes, fallback);
        }
    }
}
