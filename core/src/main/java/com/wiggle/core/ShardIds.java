package com.wiggle.core;

import java.util.OptionalInt;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Ids that carry the shard holding their instance: {@code {prefix}.s{shard}.{rest}}, e.g.
 * {@code wfi.s3.01k6...}. The shard is fixed when the id is minted and read back verbatim, never
 * recomputed. An id in any other shape -- a bare {@code wfi_...}, or one minted under the removed
 * cell coordinator -- carries no shard and belongs to the home shard.
 *
 * <p>An id may also carry a partition of its shard: {@code {prefix}.s{shard}.p{partition}.{rest}}, e.g.
 * {@code wfi.s3.p17.01k6...}. The partition picks the one server node that applies the instance's
 * writes (spec chapter 87); an id without one is applied by any node under the instance lock.
 *
 * <p>An id derived from another (a token from its instance, a child from the token that starts it)
 * {@linkplain #inherit inherits} the owner's form: the owner's shard and partition when it has them,
 * the bare form when it has none. Either way the derived id routes to wherever its owner lives.
 */
public final class ShardIds {

    /** Instance-id columns hold 128 characters. */
    public static final int MAX_LENGTH = 128;

    private static final Pattern SHARDED = Pattern.compile(
            "^([a-z]+)\\.s(0|[1-9][0-9]{0,8})(?:\\.p(0|[1-9][0-9]{0,8}))?\\.([^.]+)$");
    private static final Pattern PREFIX = Pattern.compile("^[a-z]+$");

    private ShardIds() {}

    /** A new id on {@code shard}. */
    public static String next(String prefix, int shard) {
        return format(prefix, shard, Ids.token());
    }

    /** A new id on {@code partition} of {@code shard}. */
    public static String next(String prefix, int shard, int partition) {
        return format(prefix, shard, partition, Ids.token());
    }

    /**
     * Builds {@code {prefix}.s{shard}.{rest}}. The prefix is lowercase letters; {@code rest} is
     * non-empty and holds no {@code '.'}.
     */
    public static String format(String prefix, int shard, String rest) {
        return format(prefix, shard, -1, rest);
    }

    /**
     * Builds {@code {prefix}.s{shard}.p{partition}.{rest}}, or the unpartitioned form when
     * {@code partition} is negative.
     */
    public static String format(String prefix, int shard, int partition, String rest) {
        if (prefix == null || !PREFIX.matcher(prefix).matches()) {
            throw new IllegalArgumentException("an id prefix is lowercase letters: '" + prefix + "'");
        }
        if (shard < 0) throw new IllegalArgumentException("a shard is not negative: " + shard);
        if (rest == null || rest.isEmpty() || rest.indexOf('.') >= 0) {
            throw new IllegalArgumentException("an id's last segment is non-empty and holds no '.': '"
                    + rest + "'");
        }
        String id = prefix + ".s" + shard + (partition < 0 ? "" : ".p" + partition) + "." + rest;
        if (id.length() > MAX_LENGTH) {
            throw new IllegalArgumentException("id would be " + id.length() + " characters, over the "
                    + MAX_LENGTH + " an id column holds");
        }
        return id;
    }

    /** The shard {@code id} carries, or empty when it carries none and so belongs to the home shard. */
    public static OptionalInt shardOf(String id) {
        if (id == null) return OptionalInt.empty();
        Matcher m = SHARDED.matcher(id);
        return m.matches() ? OptionalInt.of(Integer.parseInt(m.group(2))) : OptionalInt.empty();
    }

    /** The partition {@code id} carries, or empty when it carries none. */
    public static OptionalInt partitionOf(String id) {
        if (id == null) return OptionalInt.empty();
        Matcher m = SHARDED.matcher(id);
        return m.matches() && m.group(3) != null ? OptionalInt.of(Integer.parseInt(m.group(3))) : OptionalInt.empty();
    }

    /** {@code id} moved onto {@code partition} of its own shard, keeping its prefix and last segment. */
    public static String withPartition(String id, int partition) {
        if (partition < 0) throw new IllegalArgumentException("a partition is not negative: " + partition);
        Matcher m = SHARDED.matcher(id == null ? "" : id);
        if (!m.matches()) throw new IllegalArgumentException("not a sharded id: '" + id + "'");
        return format(m.group(1), Integer.parseInt(m.group(2)), partition, m.group(4));
    }

    /** A new id for something {@code ownerId} owns, on the owner's shard and partition, in the owner's form. */
    public static String inherit(String prefix, String ownerId) {
        OptionalInt shard = shardOf(ownerId);
        if (shard.isEmpty()) return Ids.next(prefix);
        OptionalInt partition = partitionOf(ownerId);
        return partition.isPresent()
                ? next(prefix, shard.getAsInt(), partition.getAsInt())
                : next(prefix, shard.getAsInt());
    }
}
