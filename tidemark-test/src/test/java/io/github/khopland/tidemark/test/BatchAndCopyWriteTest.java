package io.github.khopland.tidemark.test;

import java.io.StringReader;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.IntStream;

import io.github.khopland.tidemark.FeedSpec;
import io.github.khopland.tidemark.Outcome;

import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Verifies chunked {@code batchUpdate}, PostgreSQL {@code COPY ... FROM STDIN} via {@code copyIn}
 * and {@code copyInRaw}, escaping, rollback atomicity, and temp-table COPY upserts.
 */
final class BatchAndCopyWriteTest {

    record RecordRow(long id, @Nullable String note, boolean active, byte @Nullable [] raw) {}

    @RegisterExtension
    final FeedTester tester = FeedTester.of();

    @BeforeEach
    void createTables() throws Exception {
        try (Connection conn = tester.dataSource().getConnection(); Statement st = conn.createStatement()) {
            st.execute("""
                CREATE TABLE bulk_items (
                    id      bigint PRIMARY KEY,
                    note    text,
                    active  boolean NOT NULL,
                    raw     bytea
                )""");
        }
    }

    @Test
    void chunkedBatchUpdateFlushesAllRowsAtomically() throws Exception {
        MemoryFeed<Integer> source = MemoryFeed.<Integer>of()
            .append(IntStream.rangeClosed(1, 25).boxed().toList());
        List<int[]> counts = new ArrayList<>();

        FeedSpec<Integer> spec = FeedSpec.named("batch-items")
            .from(source)
            .forEachPage((entries, ctx) -> {
                int[] updated = ctx.batchUpdate(
                    "INSERT INTO bulk_items (id, note, active) VALUES (?, ?, ?) ON CONFLICT (id) DO NOTHING",
                    entries, 7, (ps, e) -> {
                        ps.setLong(1, e.value());
                        ps.setString(2, "item-" + e.value());
                        ps.setBoolean(3, e.value() % 2 == 0);
                    });
                counts.add(updated);
            });

        try (var feeds = tester.node(b -> b.spec(spec))) {
            tester.read(feeds);
            assertThat(counts).singleElement().satisfies(arr -> assertThat(arr).hasSize(25));
            assertThat(countRows()).isEqualTo(25);
        }
    }

    @Test
    void copyInEscapesSpecialCharactersNullsBytesAndStreamsMultipleBuffers() throws Exception {
        List<RecordRow> batch = new ArrayList<>();
        batch.add(new RecordRow(1, "line1\nline2\ttab\\slash\r\n\"quotes\" æøå", true, "hello".getBytes(StandardCharsets.UTF_8)));
        batch.add(new RecordRow(2, null, false, null));
        for (int i = 3; i <= 600; i++) {
            batch.add(new RecordRow(i, "payload-" + i + "-" + "x".repeat(80), i % 2 == 0, new byte[]{(byte) i, (byte) (i >> 8)}));
        }
        MemoryFeed<RecordRow> source = MemoryFeed.<RecordRow>of().append(batch);
        AtomicLong copied = new AtomicLong();

        FeedSpec<RecordRow> spec = FeedSpec.named("copy-items")
            .from(source)
            .pageSize(1_000)
            .forEachPage((entries, ctx) -> {
                long n = ctx.copyIn("public.bulk_items", List.of("id", "note", "active", "raw"), entries,
                    (row, e) -> row
                        .number(e.value().id())
                        .text(e.value().note())
                        .flag(e.value().active())
                        .bytes(e.value().raw()));
                copied.addAndGet(n);
            });

        try (var feeds = tester.node(b -> b.spec(spec))) {
            tester.read(feeds);
            assertThat(copied.get()).isEqualTo(600);
            assertThat(countRows()).isEqualTo(600);

            try (Connection conn = tester.dataSource().getConnection();
                 PreparedStatement ps = conn.prepareStatement("SELECT note, active, raw FROM bulk_items WHERE id = ?")) {
                ps.setLong(1, 1);
                try (ResultSet rs = ps.executeQuery()) {
                    assertThat(rs.next()).isTrue();
                    assertThat(rs.getString("note")).isEqualTo("line1\nline2\ttab\\slash\r\n\"quotes\" æøå");
                    assertThat(rs.getBoolean("active")).isTrue();
                    assertThat(rs.getBytes("raw")).isEqualTo("hello".getBytes(StandardCharsets.UTF_8));
                }
                ps.setLong(1, 2);
                try (ResultSet rs = ps.executeQuery()) {
                    assertThat(rs.next()).isTrue();
                    assertThat(rs.getString("note")).isNull();
                    assertThat(rs.getBoolean("active")).isFalse();
                    assertThat(rs.getBytes("raw")).isNull();
                }
            }
        }
    }

    @Test
    void copyInRollsBackAtomicallyOnErrorAndSupportsTempTableUpsert() throws Exception {
        MemoryFeed<RecordRow> source = MemoryFeed.<RecordRow>of().append(List.of(
            new RecordRow(10, "v1", true, null),
            new RecordRow(11, "v1", false, null)
        ));
        AtomicBoolean failFirst = new AtomicBoolean(true);

        FeedSpec<RecordRow> spec = FeedSpec.named("copy-upsert")
            .from(source)
            .onPage((entries, ctx) -> {
                ctx.execute("CREATE TEMP TABLE IF NOT EXISTS staging_items (LIKE bulk_items) ON COMMIT DROP");
                ctx.execute("TRUNCATE staging_items");
                ctx.copyIn("staging_items", List.of("id", "note", "active", "raw"), entries, (row, e) -> row
                    .number(e.value().id())
                    .text(e.value().note())
                    .flag(e.value().active())
                    .bytes(e.value().raw()));
                ctx.update("""
                    INSERT INTO bulk_items (id, note, active, raw)
                    SELECT id, note, active, raw FROM staging_items
                    ON CONFLICT (id) DO UPDATE SET note = EXCLUDED.note, active = EXCLUDED.active""");
                if (failFirst.compareAndSet(true, false)) {
                    throw new IllegalStateException("simulated crash after COPY");
                }
                return Outcome.ok();
            });

        try (var feeds = tester.node(b -> b.spec(spec))) {
            // First poll fails after COPY -> everything rolled back
            tester.read(feeds);
            assertThat(countRows()).isZero();

            // Retry succeeds cleanly
            tester.advanceClock(java.time.Duration.ofSeconds(10));
            feeds.feed("copy-upsert").pollNow();
            tester.read(feeds);
            assertThat(countRows()).isEqualTo(2);

            // Second page updates id=10 via temp-table COPY upsert
            source.append(new RecordRow(10, "v2", false, null));
            feeds.feed("copy-upsert").pollNow();
            tester.read(feeds);
            assertThat(countRows()).isEqualTo(2);
            try (Connection conn = tester.dataSource().getConnection();
                 Statement st = conn.createStatement();
                 ResultSet rs = st.executeQuery("SELECT note, active FROM bulk_items WHERE id = 10")) {
                assertThat(rs.next()).isTrue();
                assertThat(rs.getString("note")).isEqualTo("v2");
                assertThat(rs.getBoolean("active")).isFalse();
            }
        }
    }

    @Test
    void copyInRawCsvAndColumnCountMismatchCancelCleanly() throws Exception {
        MemoryFeed<String> source = MemoryFeed.<String>of().append("100,csv-note,true\n101,second,false\n");
        AtomicLong copied = new AtomicLong();

        FeedSpec<String> spec = FeedSpec.named("copy-raw")
            .from(source)
            .forEach((entry, ctx) -> {
                long n = ctx.copyInRaw(
                    "COPY bulk_items (id, note, active) FROM STDIN (FORMAT csv)",
                    new StringReader(entry.value()));
                copied.addAndGet(n);
            });

        try (var feeds = tester.node(b -> b.spec(spec))) {
            tester.read(feeds);
            assertThat(copied.get()).isEqualTo(2);
            assertThat(countRows()).isEqualTo(2);
        }

        // Column count mismatch cancels COPY cleanly without corrupting connection
        MemoryFeed<String> badSource = MemoryFeed.<String>of().append("bad");
        FeedSpec<String> badSpec = FeedSpec.named("copy-mismatch")
            .from(badSource)
            .forEachPage((entries, ctx) -> assertThatThrownBy(() ->
                ctx.copyIn("bulk_items", List.of("id", "note", "active"), entries, (row, _) -> row.number(1)))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("Expected 3 COPY columns"));

        try (var feeds = tester.node(b -> b.spec(badSpec))) {
            tester.read(feeds);
        }
    }

    private long countRows() throws Exception {
        try (Connection conn = tester.dataSource().getConnection();
             Statement st = conn.createStatement();
             ResultSet rs = st.executeQuery("SELECT count(*) FROM bulk_items")) {
            rs.next();
            return rs.getLong(1);
        }
    }
}
