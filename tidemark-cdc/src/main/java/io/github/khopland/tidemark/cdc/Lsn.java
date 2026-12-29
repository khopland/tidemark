package io.github.khopland.tidemark.cdc;

import java.util.Locale;
import java.util.Objects;

import io.github.khopland.tidemark.source.CursorCodec;

/**
 * PostgreSQL Log Sequence Number (LSN), represented as an unsigned 64-bit integer and formatted
 * in standard Postgres hex notation ({@code X/Y}, e.g. {@code 0/16B3748}).
 */
public record Lsn(long value) implements Comparable<Lsn> {

    public static final Lsn ZERO = new Lsn(0L);

    public static final CursorCodec<Lsn> CODEC = new CursorCodec<>() {
        @Override
        public String encode(Lsn cursor) {
            return cursor.format();
        }

        @Override
        public Lsn decode(String text) {
            return Lsn.parse(text);
        }
    };

    /** Formats as uppercase Postgres LSN hex string {@code upper/lower}. */
    public String format() {
        long hi = value >>> 32;
        long lo = value & 0xFFFF_FFFFL;
        return Long.toHexString(hi).toUpperCase(Locale.ROOT) + "/" + Long.toHexString(lo).toUpperCase(Locale.ROOT);
    }

    /** Parses a Postgres LSN string such as {@code 0/16B3748}. */
    public static Lsn parse(String text) {
        Objects.requireNonNull(text, "text");
        int slash = text.indexOf('/');
        if (slash <= 0 || slash == text.length() - 1 || text.indexOf('/', slash + 1) >= 0) {
            throw new IllegalArgumentException("Invalid Postgres LSN: '" + text + "'");
        }
        try {
            long hi = Long.parseUnsignedLong(text.substring(0, slash), 16);
            long lo = Long.parseUnsignedLong(text.substring(slash + 1), 16);
            if (hi > 0xFFFF_FFFFL || lo > 0xFFFF_FFFFL) {
                throw new IllegalArgumentException("LSN component out of 32-bit range: '" + text + "'");
            }
            return new Lsn((hi << 32) | lo);
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException("Invalid Postgres LSN: '" + text + "'", e);
        }
    }

    @Override
    public int compareTo(Lsn other) {
        return Long.compareUnsigned(this.value, other.value);
    }

    @Override
    public String toString() {
        return format();
    }
}
