package io.github.khopland.tidemark;

import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * A statement from the {@code sql/} directory. Parameters are written {@code :name::type}; {@code :now} and {@code :clock} are
 * the database's transaction and wall clock, moved by the test clock's offset. Tables are written {@code tidemark.table}, and
 * get the schema that is configured. {@code {{> file}}} includes another file and {@code {{name}}} is a slot that the caller of
 * {@link #load} fills.
 */
final class Sql {

    private static final Pattern INCLUDE = Pattern.compile("\\{\\{> ([\\w/]+)}}\\n?");
    private static final Pattern SLOT = Pattern.compile("\\{\\{\\w+}}");
    private static final Pattern COMMENT = Pattern.compile("--.*");
    private static final Pattern PARAM = Pattern.compile("(?<![:\\w]):([a-z_]+)::([a-z0-9]+(?:\\[])?)");
    private static final Pattern SCHEMA = Pattern.compile("(?<![\\w.])tidemark\\.(?=[a-z])");

    record Param(String name, String type) {}

    final List<Param> params = new ArrayList<>();
    private final String template;

    private Sql(String text) {
        Matcher m = PARAM.matcher(COMMENT.matcher(text).replaceAll(""));
        this.template = m.replaceAll(r -> {
            params.add(new Param(r.group(1), r.group(2)));
            return "?::" + r.group(2);
        }).strip();
    }

    /** Loads a statement; {@code slots} are name, text, name, text... */
    static Sql load(String name, String... slots) {
        String text = include(read("sql/" + name));
        for (int i = 0; i < slots.length; i += 2) {
            String slot = "{{" + slots[i] + "}}";
            if (!text.contains(slot)) {
                throw new IllegalStateException(name + ".sql has no slot " + slot);
            }
            text = include(text.replace(slot, slots[i + 1]));
        }
        if (SLOT.matcher(text).find()) {
            throw new IllegalStateException(name + ".sql has an unfilled slot");
        }
        return new Sql(text);
    }

    private static String include(String text) {
        Matcher m = INCLUDE.matcher(text);
        return m.find() ? include(m.replaceAll(r -> Matcher.quoteReplacement(read("sql/" + r.group(1))))) : text;
    }

    static String read(String name) {
        try (InputStream in = Sql.class.getResourceAsStream(name + ".sql")) {
            if (in == null) {
                throw new IllegalStateException("Missing SQL resource " + name + ".sql");
            }
            return new String(in.readAllBytes(), StandardCharsets.UTF_8);
        } catch (IOException e) {
            throw new UncheckedIOException("Failed to read SQL resource " + name, e);
        }
    }

    /** The statement with JDBC placeholders, in {@code schema}, its clocks moved by {@code offsetMicros}. */
    String text(String schema, long offsetMicros) {
        return inSchema(template.replace(":now", clock("now()", offsetMicros)).replace(":clock", clock("clock_timestamp()", offsetMicros)),
            schema);
    }

    static String inSchema(String sql, String schema) {
        return SCHEMA.matcher(sql).replaceAll(Matcher.quoteReplacement('"' + schema + "\"."));
    }

    private static String clock(String function, long offsetMicros) {
        return offsetMicros == 0L ? function : "(" + function + " + interval '" + offsetMicros + " microseconds')";
    }
}
