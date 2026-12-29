package io.github.khopland.tidemark;

import java.util.HexFormat;

import org.jspecify.annotations.Nullable;

/**
 * Row encoder for PostgreSQL {@code COPY ... FROM STDIN (FORMAT text)} streams via
 * {@link FeedContext#copyIn}. Appends tab-separated, text-escaped column values in declaration order.
 */
public final class CopyRow {

    private static final HexFormat HEX = HexFormat.of();

    private final StringBuilder out;
    private int column;

    CopyRow(StringBuilder out) {
        this.out = out;
    }

    void reset() {
        column = 0;
    }

    int writtenColumns() {
        return column;
    }

    /** Appends a PostgreSQL text-format {@code NULL} ({@code \N}). */
    public CopyRow nullValue() {
        sep();
        out.append("\\N");
        return this;
    }

    /** Appends a nullable text value with PostgreSQL COPY text-format escaping. */
    public CopyRow text(@Nullable String value) {
        if (value == null) {
            return nullValue();
        }
        sep();
        appendEscaped(value);
        return this;
    }

    /** Appends a nullable value formatted via {@link Object#toString()} and escaped for COPY text format. */
    public CopyRow value(@Nullable Object value) {
        if (value == null) {
            return nullValue();
        }
        if (value instanceof byte[] raw) {
            return bytes(raw);
        }
        return text(value.toString());
    }

    /** Appends a primitive {@code long} without escaping overhead. */
    public CopyRow number(long value) {
        sep();
        out.append(value);
        return this;
    }

    /** Appends a primitive {@code int} without escaping overhead. */
    public CopyRow number(int value) {
        sep();
        out.append(value);
        return this;
    }

    /** Appends a primitive {@code boolean} ({@code t} or {@code f}). */
    public CopyRow flag(boolean value) {
        sep();
        out.append(value ? 't' : 'f');
        return this;
    }

    /** Appends a nullable {@code bytea} value encoded in PostgreSQL hex format ({@code \\x...}). */
    public CopyRow bytes(byte @Nullable [] value) {
        if (value == null) {
            return nullValue();
        }
        sep();
        out.append("\\\\x");
        HEX.formatHex(out, value);
        return this;
    }

    private void sep() {
        if (column++ > 0) {
            out.append('\t');
        }
    }

    private void appendEscaped(String s) {
        for (int i = 0; i < s.length(); i++) {
            char c = s.charAt(i);
            switch (c) {
                case '\\' -> out.append("\\\\");
                case '\t' -> out.append("\\t");
                case '\n' -> out.append("\\n");
                case '\r' -> out.append("\\r");
                case '\b' -> out.append("\\b");
                case '\f' -> out.append("\\f");
                default -> out.append(c);
            }
        }
    }
}
