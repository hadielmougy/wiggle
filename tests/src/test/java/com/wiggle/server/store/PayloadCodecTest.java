package com.wiggle.server.store;

import com.wiggle.core.Doc;
import com.wiggle.core.Json;
import com.wiggle.server.store.TokenPayload.Frame;
import com.wiggle.server.store.TokenPayload.FrameKind;
import com.wiggle.server.store.TokenPayload.ItemRef;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** The stored shape of a token payload: only the top frame, with the depth and innermost item beside it. */
class PayloadCodecTest {

    @Test @DisplayName("a stored payload decodes into its top frame, depth, innermost item, loops and staged inputs")
    void decodesTheStoredFormat() {
        String stored = """
                {"__arm__charge":{"paid":true},\
                "__scope__":{"kind":"arm","idx":1,"view":{"id":"A-1"},"step":"pay","depth":3},\
                "__item__":{"at":1,"idx":2,"mapKey":"eu"},\
                "__loops__":{"n3":4}}""";

        TokenPayload p = PayloadCodec.decode(stored);

        assertEquals(new Frame(FrameKind.ARM, 1, null, Doc.of(Map.of("id", "A-1")), "pay"), p.top());
        assertEquals(3, p.depth());
        assertEquals(new ItemRef(1, 2, "eu"), p.item());
        assertEquals(4L, p.loopCount("n3"));
        assertEquals(Map.of("__arm__charge", Map.of("paid", true)), p.staged(),
                "everything the engine does not reserve is a staged combine input");
    }

    @Test @DisplayName("encode then decode is the identity, values and all")
    void roundTrips() {
        TokenPayload p = TokenPayload.EMPTY
                .push(FrameKind.ARM, 0, null, Doc.of(Map.of("a", 1L)))
                .push(FrameKind.ITEM, 3, "k", Doc.of(List.of("x", "y")))
                .withTopStep("s")
                .withLoopCount("guard", 9)
                .withStaged(Map.of("__arm__left", Map.of("n", 2L)));

        assertEquals(p, PayloadCodec.decode(PayloadCodec.encode(p)));
    }

    @Test @DisplayName("an empty payload stores nothing, and nothing decodes back to empty")
    void emptyIsNull() {
        assertNull(PayloadCodec.encode(TokenPayload.EMPTY));
        assertNull(PayloadCodec.encode(null));
        assertSame(TokenPayload.EMPTY, PayloadCodec.decode(null));
        assertTrue(PayloadCodec.decode("  ").isEmpty());
        assertTrue(PayloadCodec.decode("{}").isEmpty());
    }

    @Test @DisplayName("only the top frame is stored, so the stored size does not grow with depth")
    void storesOnlyTheTopFrame() {
        Doc big = Doc.of(Map.of("filler", "x".repeat(1_000)));
        TokenPayload shallow = TokenPayload.EMPTY.push(FrameKind.ITEM, 0, null, big);
        TokenPayload deep = TokenPayload.EMPTY;
        for (int i = 0; i < 50; i++) deep = deep.push(i % 2 == 0 ? FrameKind.ARM : FrameKind.ITEM, i, null, big);

        assertEquals(50, PayloadCodec.decode(PayloadCodec.encode(deep)).depth());
        assertTrue(PayloadCodec.encode(deep).length() < PayloadCodec.encode(shallow).length() + 64,
                "fifty frames deep stores one view, as one frame deep does");
    }

    @Test @DisplayName("push tracks the innermost item: an item frame replaces it, an arm frame keeps it")
    void pushTracksTheInnermostItem() {
        TokenPayload arm = TokenPayload.EMPTY.push(FrameKind.ARM, 0, null, Doc.of(1L));
        assertNull(arm.item(), "an arm alone is no item");
        TokenPayload item = arm.push(FrameKind.ITEM, 4, "k", Doc.of(2L));
        assertEquals(new ItemRef(1, 4, "k"), item.item());
        TokenPayload armInItem = item.push(FrameKind.ARM, 1, null, Doc.of(3L));
        assertEquals(new ItemRef(1, 4, "k"), armInItem.item(), "an arm inside an item keeps the item");
        assertEquals(3, armInItem.depth());
        assertEquals(new ItemRef(3, 0, null), armInItem.push(FrameKind.ITEM, 0, null, Doc.of(4L)).item());
    }

    @Test @DisplayName("mapKey is written only for a forEach over a map, and its absence decodes as null")
    void mapKeyIsOptional() {
        TokenPayload arm = TokenPayload.EMPTY.push(FrameKind.ARM, 0, null, Doc.of(Map.of("a", 1L)));
        Map<?, ?> frame = (Map<?, ?>) Json.parseObject(PayloadCodec.encode(arm)).get("__scope__");
        assertFalse(frame.containsKey("mapKey"), "a frame with no map key does not gain one");
        assertEquals("arm", frame.get("kind"), "ARM is spelled lowercase on the wire");
        assertTrue(frame.containsKey("view"), "the view rides under its own key");
        assertNull(PayloadCodec.decode(PayloadCodec.encode(arm)).top().mapKey());
    }

    /**
     * A view is whatever the step returned, which is any JSON value -- a forEach over a list of
     * numbers gives each item a bare number as its entire context. Storing one must not require it
     * to be an object.
     */
    @Test @DisplayName("a scalar view survives, and so does an absent one")
    void viewsAreAnyJsonValue() {
        for (Object view : List.of(7L, "eu", true, List.of(1L, 2L), Map.of("k", "v"))) {
            TokenPayload p = TokenPayload.EMPTY.push(FrameKind.ITEM, 0, null, Doc.of(view));
            assertEquals(Doc.of(view), PayloadCodec.decode(PayloadCodec.encode(p)).top().view(),
                    view + " must round-trip unchanged");
        }
        TokenPayload nullView = PayloadCodec.decode("""
                {"__scope__":{"kind":"item","idx":0,"view":null,"depth":1}}""");
        assertEquals(Doc.of(null), nullView.top().view(), "a null view decodes rather than throwing");
    }

    @Test @DisplayName("a compensation token's snapshots ride as staged inputs")
    void compensationSnapshots() {
        TokenPayload p = TokenPayload.EMPTY.withStaged(
                Map.of("input", Map.of("id", "A-1"), "result", Map.of("id", "A-1", "paid", true)));
        TokenPayload back = PayloadCodec.decode(PayloadCodec.encode(p));
        assertEquals(p.staged(), back.staged());
        assertNull(back.top());
        assertEquals(0, back.depth());
    }

    @Test @DisplayName("every with/push returns a new value -- stored copies never alias")
    void isImmutable() {
        TokenPayload base = TokenPayload.EMPTY.push(FrameKind.ARM, 0, null, Doc.of(Map.of("v", 1L)));
        TokenPayload changed = base.withTopView(Doc.of(Map.of("v", 2L)));

        assertEquals(Doc.of(Map.of("v", 1L)), base.top().view(), "the original is untouched");
        assertEquals(Doc.of(Map.of("v", 2L)), changed.top().view());
        base.push(FrameKind.ITEM, 0, null, Doc.of("x"));
        assertEquals(1, base.depth(), "push does not grow the receiver");
    }
}
