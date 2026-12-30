package io.github.khopland.tidemark.publish;

import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/** Loads and parameterizes plain SQL statements for {@code tidemark-publish}. */
final class PublishSql {

    private static final Pattern SLOT = Pattern.compile("\\{\\{\\w+}}");
    private static final Pattern COMMENT = Pattern.compile("--.*");
    private static final Pattern PARAM = Pattern.compile("(?<![:\\w]):([a-z_]+)::([a-z0-9]+(?:\\[])?)");
    private static final Pattern SCHEMA = Pattern.compile("(?<![\\w.])tidemark\\.(?=[a-z])");

    record Param(String name, String type) {}

    final List<Param> params = new ArrayList<>();
    private final String template;

    private PublishSql(String text) {
        Matcher m = PARAM.matcher(COMMENT.matcher(text).replaceAll(""));
        this.template = m.replaceAll(r -> {
            params.add(new Param(r.group(1), r.group(2)));
            return "?::" + r.group(2);
        }).strip();
    }

    static PublishSql load(String name, String... slots) {
        String text = read("sql/" + name);
        for (int i = 0; i < slots.length; i += 2) {
            String slot = "{{" + slots[i] + "}}";
            if (!text.contains(slot)) {
                throw new IllegalStateException(name + ".sql has no slot " + slot);
            }
            text = text.replace(slot, slots[i + 1]);
        }
        if (SLOT.matcher(text).find()) {
            throw new IllegalStateException(name + ".sql has an unfilled slot");
        }
        return new PublishSql(text);
    }

    static String read(String name) {
        try (InputStream in = PublishSql.class.getResourceAsStream(name + ".sql")) {
            if (in == null) {
                throw new IllegalStateException("Missing SQL resource " + name + ".sql");
            }
            return new String(in.readAllBytes(), StandardCharsets.UTF_8);
        } catch (IOException e) {
            throw new UncheckedIOException("Failed to read SQL resource " + name, e);
        }
    }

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
