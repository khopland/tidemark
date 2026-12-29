package io.github.khopland.tidemark.cdc;

import java.util.Map;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

final class CdcCursorAndRouterTest {

    @Test
    void cursorCodecRoundTripsSnapshotAndStreamingAndOrdersProperly() {
        Lsn lsn = Lsn.parse("0/16B3748");
        CdcCursor s1 = new CdcCursor.Snapshot(lsn, 0, 100);
        CdcCursor s2 = new CdcCursor.Snapshot(lsn, 1, 0);
        CdcCursor live1 = new CdcCursor.Streaming(lsn);
        CdcCursor live2 = new CdcCursor.Streaming(Lsn.parse("0/16B3790"));

        assertThat(CdcCursor.CODEC.decode(CdcCursor.CODEC.encode(s1))).isEqualTo(s1);
        assertThat(CdcCursor.CODEC.decode(CdcCursor.CODEC.encode(live1))).isEqualTo(live1);
        assertThat(CdcCursor.CODEC.decode("0/16B3748")).isEqualTo(live1); // legacy LSN string compat

        assertThat(s1).isLessThan(s2);
        assertThat(s2).isLessThan(live1);
        assertThat(live1).isLessThan(live2);
    }

    @Test
    void routerDispatchesByTableAndOperation() {
        CdcRouter<String> router = CdcRouter.<String>builder()
            .onSnapshot("shop", "orders", (row, _) -> "SNAP:" + row.get("id"))
            .onInsert("shop", "orders", (after, _) -> "INS:" + after.get("id"))
            .onUpdate("shop", "orders", (before, after, _) -> "UPD:" + before.get("status") + "->" + after.get("status"))
            .onDelete("shop", "orders", (before, _) -> "DEL:" + before.get("id"))
            .build();

        Lsn lsn = Lsn.parse("0/10");
        assertThat(router.route(new ChangeEvent.Snapshot(lsn, "shop", "orders", Map.of("id", "1"), null))).contains("SNAP:1");
        assertThat(router.route(new ChangeEvent.Insert(lsn, "shop", "orders", Map.of("id", "2"), null))).contains("INS:2");
        assertThat(router.route(new ChangeEvent.Update(lsn, "shop", "orders", Map.of("status", "NEW"), Map.of("status", "PAID"), null)))
            .contains("UPD:NEW->PAID");
        assertThat(router.route(new ChangeEvent.Delete(lsn, "shop", "orders", Map.of("id", "2"), null))).contains("DEL:2");
        assertThat(router.route(new ChangeEvent.Insert(lsn, "shop", "other", Map.of("id", "9"), null))).isEmpty();
    }
}
