package com.wiggle.server.store;

import com.wiggle.core.Doc;

import java.util.LinkedHashMap;
import java.util.Map;

/**
 * The engine's own bookkeeping on a token, as a value rather than as reserved keys inside the
 * user's context. Three independent things travel here, and each used to be a magic key in one
 * shared JSON object the engine had to keep sorting out from the caller's data:
 *
 * <ul>
 *   <li>the nesting scope. A fork pushes an {@code ARM} frame onto each branch, a forEach an
 *       {@code ITEM} frame onto each element, and a join pops by restoring the fork token's payload.
 *       Only the {@code top} frame is carried: its view is the token's complete current context,
 *       and outside any frame that is the shared instance context. The frames beneath were frozen
 *       when their group was spawned, so each is the top frame of the fork token that spawned the
 *       next group out, reached through the token's join stack, which holds one group per frame.
 *       {@code depth} counts the frames, and {@code item} locates the innermost {@code ITEM} one,
 *       so neither needs them read.</li>
 *   <li>{@code loopCounts} -- per-loop-guard true-evaluation counts, carried along the token chain
 *       so a budget survives the whole loop.</li>
 *   <li>{@code staged} -- inputs waiting for a combine handler (each arm's result by name, or a
 *       forEach's collected results under one key), and the snapshot pair a compensator receives.
 *       Non-empty only between a join and the combine that consumes it.</li>
 * </ul>
 *
 * <p>Immutable, and shared freely: {@link Rows.Token#clone()} is shallow, so a mutable payload would
 * alias across stored copies in the in-memory store. Every {@code with}/{@code push} returns a new
 * value. Frame views are treated as immutable too -- they are replaced, never edited in place.
 */
public record TokenPayload(Frame top, int depth, ItemRef item, Map<String, Long> loopCounts,
                           Map<String, Object> staged) {

    public static final TokenPayload EMPTY = new TokenPayload(null, 0, null, Map.of(), Map.of());

    /** Which construct pushed a frame. An {@code ITEM} frame also carries the element's position. */
    public enum FrameKind { ARM, ITEM }

    /**
     * One nesting level's private view of the context. {@code idx} is the arm's or item's position
     * in fork order; {@code mapKey} is the source key when a forEach iterated a map, else null;
     * {@code step} is the last worker step that ran in it, null before any has.
     */
    public record Frame(FrameKind kind, long idx, String mapKey, Doc view, String step) {

        public Frame(FrameKind kind, long idx, String mapKey, Doc view) {
            this(kind, idx, mapKey, view, null);
        }
    }

    /** The innermost {@code ITEM} frame: its position in the stack, outermost 0, and the element's
     *  index and source map key -- where a step's ambient item index, map key and base come from. */
    public record ItemRef(int at, long idx, String mapKey) {}

    public TokenPayload {
        loopCounts = loopCounts == null ? Map.of() : Map.copyOf(loopCounts);
        staged = staged == null ? Map.of() : Map.copyOf(staged);
    }

    public boolean isEmpty() {
        return top == null && loopCounts.isEmpty() && staged.isEmpty();
    }

    /** This payload with one more frame on the stack -- what a fork or forEach hands each child. */
    public TokenPayload push(FrameKind kind, long idx, String mapKey, Doc view) {
        ItemRef innermost = kind == FrameKind.ITEM ? new ItemRef(depth, idx, mapKey) : item;
        return new TokenPayload(new Frame(kind, idx, mapKey, view), depth + 1, innermost, loopCounts, staged);
    }

    /** Replaces the top frame's view. A no-op outside any scope, where the view is the shared context. */
    public TokenPayload withTopView(Doc view) {
        if (top == null) return this;
        return withTop(new Frame(top.kind(), top.idx(), top.mapKey(), view, top.step()));
    }

    /** Records {@code step} as the last that ran in the top frame. A no-op outside any scope. */
    public TokenPayload withTopStep(String step) {
        if (top == null) return this;
        return withTop(new Frame(top.kind(), top.idx(), top.mapKey(), top.view(), step));
    }

    private TokenPayload withTop(Frame frame) {
        return new TokenPayload(frame, depth, item, loopCounts, staged);
    }

    public long loopCount(String nodeId) {
        return loopCounts.getOrDefault(nodeId, 0L);
    }

    public TokenPayload withLoopCount(String nodeId, long count) {
        Map<String, Long> next = new LinkedHashMap<>(loopCounts);
        next.put(nodeId, count);
        return new TokenPayload(top, depth, item, next, staged);
    }

    public TokenPayload withStaged(Map<String, Object> inputs) {
        return new TokenPayload(top, depth, item, loopCounts, inputs);
    }

    /** Drops the staged inputs, once the combine that was waiting for them has run. */
    public TokenPayload withoutStaged() {
        return staged.isEmpty() ? this : new TokenPayload(top, depth, item, loopCounts, Map.of());
    }
}
