package io.github.khopland.tidemark.publish;

import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;
import java.util.function.UnaryOperator;

import org.jspecify.annotations.Nullable;

/**
 * Chains {@link Upcaster} steps by event type and integer schema version.
 *
 * <p>Published events carry optional {@value #TYPE_HEADER} and {@value #VERSION_HEADER} headers.
 * When reading an event whose version is older than the latest registered step for its type,
 * each matching {@code v -> v + 1} upcaster runs in order before the {@link EventCodec} decodes it.
 */
public final class UpcasterRegistry {

    /** Header identifying the logical event type (e.g. {@code order.created}). */
    public static final String TYPE_HEADER = "tidemark-type";
    /** Header identifying the 1-based integer schema version (e.g. {@code 1}, {@code 2}). */
    public static final String VERSION_HEADER = "tidemark-version";

    private static final UpcasterRegistry EMPTY = new UpcasterRegistry(Map.of());

    private record Key(String eventType, int fromVersion) {}

    private final Map<Key, Upcaster> steps;

    private UpcasterRegistry(Map<Key, Upcaster> steps) {
        this.steps = Map.copyOf(steps);
    }

    public static UpcasterRegistry empty() {
        return EMPTY;
    }

    public static Builder builder() {
        return new Builder();
    }

    public boolean isEmpty() {
        return steps.isEmpty();
    }

    /**
     * Applies all registered upcasters starting from {@code headers}'s {@value #TYPE_HEADER} and
     * {@value #VERSION_HEADER} (defaulting to version 1 if type is present without version).
     */
    public Result apply(byte[] payload, String contentType, Map<String, String> headers) throws Exception {
        if (steps.isEmpty()) {
            return new Result(payload, headers);
        }
        String type = headers.get(TYPE_HEADER);
        if (type == null || type.isBlank()) {
            return new Result(payload, headers);
        }
        int version = parseVersion(headers.get(VERSION_HEADER));
        byte[] current = payload;
        int upgraded = version;
        while (true) {
            Upcaster next = steps.get(new Key(type, upgraded));
            if (next == null) {
                break;
            }
            current = Objects.requireNonNull(next.upcast(current, contentType), "Upcaster returned null payload");
            upgraded++;
        }
        if (upgraded == version) {
            return new Result(payload, headers);
        }
        Map<String, String> updatedHeaders = new HashMap<>(headers);
        updatedHeaders.put(VERSION_HEADER, Integer.toString(upgraded));
        return new Result(current, Map.copyOf(updatedHeaders));
    }

    private static int parseVersion(@Nullable String raw) {
        if (raw == null || raw.isBlank()) {
            return 1;
        }
        try {
            int parsed = Integer.parseInt(raw.trim());
            if (parsed < 1) {
                throw new IllegalArgumentException("Schema version must be >= 1, not " + parsed);
            }
            return parsed;
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException("Invalid " + VERSION_HEADER + " header: '" + raw + "'", e);
        }
    }

    /** Upgraded payload and headers. */
    public static final class Result {
        private final byte[] payload;
        private final Map<String, String> headers;

        Result(byte[] payload, Map<String, String> headers) {
            this.payload = payload;
            this.headers = headers;
        }

        public byte[] payload() {
            return payload;
        }

        public Map<String, String> headers() {
            return headers;
        }
    }

    public static final class Builder {
        private final Map<Key, Upcaster> steps = new HashMap<>();

        private Builder() {}

        /** Registers a binary upcaster from {@code fromVersion} to {@code fromVersion + 1}. */
        public Builder register(String eventType, int fromVersion, Upcaster upcaster) {
            Objects.requireNonNull(eventType, "eventType");
            Objects.requireNonNull(upcaster, "upcaster");
            if (fromVersion < 1) {
                throw new IllegalArgumentException("fromVersion must be >= 1, not " + fromVersion);
            }
            Key key = new Key(eventType, fromVersion);
            if (steps.putIfAbsent(key, upcaster) != null) {
                throw new IllegalArgumentException("Duplicate upcaster for " + eventType + " v" + fromVersion);
            }
            return this;
        }

        /** Registers a UTF-8 text (e.g. JSON) upcaster from {@code fromVersion} to {@code fromVersion + 1}. */
        public Builder registerText(String eventType, int fromVersion, UnaryOperator<String> upcaster) {
            Objects.requireNonNull(upcaster, "upcaster");
            return register(eventType, fromVersion, (bytes, _) ->
                Objects.requireNonNull(upcaster.apply(new String(bytes, StandardCharsets.UTF_8)), "Upcaster returned null")
                    .getBytes(StandardCharsets.UTF_8));
        }

        public UpcasterRegistry build() {
            return steps.isEmpty() ? EMPTY : new UpcasterRegistry(steps);
        }
    }
}
