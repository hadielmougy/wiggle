package com.wiggle.server.store;

import com.wiggle.core.Doc;
import com.wiggle.core.Json;
import com.wiggle.server.store.TokenPayload.Frame;
import com.wiggle.server.store.TokenPayload.FrameKind;
import com.wiggle.server.store.TokenPayload.ItemRef;

import java.util.LinkedHashMap;
import java.util.Map;

/**
 * The only place a token payload is JSON. Every store encodes on write and decodes on read, so the
 * engine above never sees the text and the column format stays one decision in one file.
 *
 * <p>A single object: the top scope frame under {@code __scope__} (with the stack depth beside its
 * fields), the innermost item under {@code __item__}, the loop counts under {@code __loops__}, and
 * the staged combine inputs as ordinary keys beside them. Only the top frame is stored, so a row's
 * size does not grow with nesting depth.
 */
public final class PayloadCodec {

    private static final String SCOPE = "__scope__";
    private static final String ITEM = "__item__";
    private static final String LOOPS = "__loops__";
    private static final String KIND = "kind";
    private static final String IDX = "idx";
    private static final String MAP_KEY = "mapKey";
    private static final String VIEW = "view";
    private static final String STEP = "step";
    private static final String DEPTH = "depth";
    private static final String AT = "at";

    private PayloadCodec() {}

    /** Null or blank text is an empty payload -- what a token outside every scope carries. */
    public static TokenPayload decode(String json) {
        if (json == null || json.isBlank()) return TokenPayload.EMPTY;
        Map<String, Object> m = Json.parseObject(json);
        Map<String, Object> scope = object(m.remove(SCOPE));
        Map<String, Object> item = object(m.remove(ITEM));
        Map<String, Long> loops = loops(m.remove(LOOPS));
        return new TokenPayload(
                scope == null ? null : frame(scope),
                scope == null ? 0 : ((Number) scope.get(DEPTH)).intValue(),
                item == null ? null : new ItemRef(((Number) item.get(AT)).intValue(),
                        ((Number) item.get(IDX)).longValue(), string(item.get(MAP_KEY))),
                loops, m);   // whatever is left is staged
    }

    /** Null for an empty payload, so a token that carries nothing stores nothing. */
    public static String encode(TokenPayload payload) {
        if (payload == null || payload.isEmpty()) return null;
        Map<String, Object> m = new LinkedHashMap<>(payload.staged());
        if (payload.top() != null) m.put(SCOPE, frameJson(payload.top(), payload.depth()));
        if (payload.item() != null) {
            Map<String, Object> item = new LinkedHashMap<>();
            item.put(AT, payload.item().at());
            item.put(IDX, payload.item().idx());
            if (payload.item().mapKey() != null) item.put(MAP_KEY, payload.item().mapKey());
            m.put(ITEM, item);
        }
        if (!payload.loopCounts().isEmpty()) m.put(LOOPS, new LinkedHashMap<>(payload.loopCounts()));
        return Json.write(m);
    }

    private static Map<String, Object> frameJson(Frame f, int depth) {
        Map<String, Object> out = new LinkedHashMap<>();
        out.put(KIND, f.kind() == FrameKind.ARM ? "arm" : "item");
        out.put(IDX, f.idx());
        if (f.mapKey() != null) out.put(MAP_KEY, f.mapKey());
        out.put(VIEW, f.view().raw());
        if (f.step() != null) out.put(STEP, f.step());
        out.put(DEPTH, depth);
        return out;
    }

    private static Frame frame(Map<String, Object> m) {
        return new Frame(
                "item".equals(m.get(KIND)) ? FrameKind.ITEM : FrameKind.ARM,
                ((Number) m.get(IDX)).longValue(),
                string(m.get(MAP_KEY)),
                Doc.of(m.get(VIEW)),
                string(m.get(STEP)));
    }

    private static Map<String, Object> object(Object raw) {
        return raw == null ? null : Json.asObject(raw);
    }

    private static String string(Object raw) {
        return raw == null ? null : String.valueOf(raw);
    }

    private static Map<String, Long> loops(Object raw) {
        if (raw == null) return Map.of();
        Map<String, Long> out = new LinkedHashMap<>();
        Json.asObject(raw).forEach((k, v) -> out.put(k, ((Number) v).longValue()));
        return out;
    }
}
