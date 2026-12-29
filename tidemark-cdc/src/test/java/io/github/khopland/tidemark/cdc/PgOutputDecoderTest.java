package io.github.khopland.tidemark.cdc;

import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

final class PgOutputDecoderTest {

    @Test
    void lsnRoundTripsAndOrdersUnsigned() {
        Lsn a = Lsn.parse("0/16B3748");
        Lsn b = Lsn.parse("1/0");
        assertThat(a.format()).isEqualTo("0/16B3748");
        assertThat(Lsn.CODEC.decode(Lsn.CODEC.encode(a))).isEqualTo(a);
        assertThat(a).isLessThan(b);
        assertThatThrownBy(() -> Lsn.parse("not-an-lsn")).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void decodesRelationInsertUpdateDelete() throws Exception {
        PgOutputDecoder decoder = new PgOutputDecoder();
        // Begin
        assertThat(decoder.decode(beginFrame(0x100L, 1_000_000L, 42), new Lsn(0x100L))).isNull();
        // Relation OID 16384: shop.orders (id, status)
        assertThat(decoder.decode(relationFrame(16384, "shop", "orders", "id", "status"), new Lsn(0x101L))).isNull();

        // Insert
        ChangeEvent inserted = decoder.decode(insertFrame(16384, "ord-1", "NEW"), new Lsn(0x102L));
        assertThat(inserted).isInstanceOf(ChangeEvent.Insert.class);
        ChangeEvent.Insert ins = (ChangeEvent.Insert) inserted;
        assertThat(ins.schema()).isEqualTo("shop");
        assertThat(ins.table()).isEqualTo("orders");
        assertThat(ins.after()).containsEntry("id", "ord-1").containsEntry("status", "NEW");
        assertThat(ins.lsn()).isEqualTo(new Lsn(0x102L));

        // Update with old tuple
        ChangeEvent updated = decoder.decode(updateFrame(16384, "ord-1", "NEW", "ord-1", "PAID"), new Lsn(0x103L));
        assertThat(updated).isInstanceOf(ChangeEvent.Update.class);
        ChangeEvent.Update upd = (ChangeEvent.Update) updated;
        assertThat(upd.before()).containsEntry("status", "NEW");
        assertThat(upd.after()).containsEntry("status", "PAID");

        // Delete
        ChangeEvent deleted = decoder.decode(deleteFrame(16384, "ord-1", null), new Lsn(0x104L));
        assertThat(deleted).isInstanceOf(ChangeEvent.Delete.class);
        ChangeEvent.Delete del = (ChangeEvent.Delete) deleted;
        assertThat(del.before()).containsEntry("id", "ord-1").containsEntry("status", null);
    }

    private static ByteBuffer beginFrame(long finalLsn, long tsMicros, int xid) throws IOException {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        DataOutputStream d = new DataOutputStream(out);
        d.writeByte('B');
        d.writeLong(finalLsn);
        d.writeLong(tsMicros);
        d.writeInt(xid);
        return ByteBuffer.wrap(out.toByteArray());
    }

    private static ByteBuffer relationFrame(int oid, String schema, String table, String... cols) throws IOException {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        DataOutputStream d = new DataOutputStream(out);
        d.writeByte('R');
        d.writeInt(oid);
        writeCString(d, schema);
        writeCString(d, table);
        d.writeByte('d');
        d.writeShort(cols.length);
        for (String col : cols) {
            d.writeByte(0);
            writeCString(d, col);
            d.writeInt(25); // text
            d.writeInt(-1);
        }
        return ByteBuffer.wrap(out.toByteArray());
    }

    private static ByteBuffer insertFrame(int oid, String... vals) throws IOException {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        DataOutputStream d = new DataOutputStream(out);
        d.writeByte('I');
        d.writeInt(oid);
        d.writeByte('N');
        writeTuple(d, vals);
        return ByteBuffer.wrap(out.toByteArray());
    }

    private static ByteBuffer updateFrame(int oid, String oldId, String oldStatus, String newId, String newStatus) throws IOException {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        DataOutputStream d = new DataOutputStream(out);
        d.writeByte('U');
        d.writeInt(oid);
        d.writeByte('O');
        writeTuple(d, oldId, oldStatus);
        d.writeByte('N');
        writeTuple(d, newId, newStatus);
        return ByteBuffer.wrap(out.toByteArray());
    }

    private static ByteBuffer deleteFrame(int oid, String... vals) throws IOException {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        DataOutputStream d = new DataOutputStream(out);
        d.writeByte('D');
        d.writeInt(oid);
        d.writeByte('K');
        writeTuple(d, vals);
        return ByteBuffer.wrap(out.toByteArray());
    }

    private static void writeTuple(DataOutputStream d, String... vals) throws IOException {
        d.writeShort(vals.length);
        for (String val : vals) {
            if (val == null) {
                d.writeByte('n');
            } else {
                byte[] b = val.getBytes(StandardCharsets.UTF_8);
                d.writeByte('t');
                d.writeInt(b.length);
                d.write(b);
            }
        }
    }

    private static void writeCString(DataOutputStream d, String text) throws IOException {
        d.write(text.getBytes(StandardCharsets.UTF_8));
        d.writeByte(0);
    }
}
