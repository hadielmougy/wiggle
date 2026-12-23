package com.wiggle.server.engine;

import java.util.Locale;

/**
 * Partition ownership settings (spec chapter 87), as far as the report-path spike builds them.
 *
 * @param partitions   partitions per instance shard; {@code 0} turns partitioning off
 * @param batchMax     commands one batch drains from a mailbox
 * @param lingerMicros how long a batch waits for more commands once it holds one
 * @param mailboxMax   commands one mailbox holds; a report beyond it is applied on the locked path
 * @param variant      what a batch does with the commands it drained
 */
public record Partitioning(int partitions, int batchMax, long lingerMicros, int mailboxMax, Variant variant) {

    /** The spike variants of spec chapter 87 §8.1 that keep the instance row lock. */
    public enum Variant {
        /** One command per transaction, applied in mailbox order. */
        C0,
        /** Every command of a batch in one transaction and one commit. */
        C1,
        /** C1 fed from the command backlog of spec chapter 87 §4, this node owning every partition. */
        B1
    }

    public static final Partitioning OFF = new Partitioning(0, 64, 0, 4096, Variant.C1);

    public Partitioning {
        if (partitions < 0) throw new IllegalArgumentException("partitions is not negative: " + partitions);
        if (batchMax < 1) throw new IllegalArgumentException("a batch holds at least one command: " + batchMax);
        if (lingerMicros < 0) throw new IllegalArgumentException("linger is not negative: " + lingerMicros);
        if (mailboxMax < 1) throw new IllegalArgumentException("a mailbox holds at least one command: " + mailboxMax);
        if (variant == null) throw new IllegalArgumentException("a variant is required");
    }

    public boolean on() {
        return partitions > 0;
    }

    /** {@code WIGGLE_PARTITIONS}, {@code WIGGLE_PARTITION_BATCH_MAX}, {@code WIGGLE_PARTITION_LINGER_MICROS},
     *  {@code WIGGLE_PARTITION_MAILBOX_MAX} and {@code WIGGLE_PARTITION_VARIANT}, each defaulting to {@link #OFF}'s. */
    public static Partitioning fromEnvironment() {
        String variant = System.getProperty("wiggle.partition.variant", System.getenv("WIGGLE_PARTITION_VARIANT"));
        return new Partitioning(
                (int) ServerEnv.envLong("wiggle.partitions", "WIGGLE_PARTITIONS", OFF.partitions),
                (int) ServerEnv.envLong("wiggle.partition.batchMax", "WIGGLE_PARTITION_BATCH_MAX", OFF.batchMax),
                ServerEnv.envLong("wiggle.partition.lingerMicros", "WIGGLE_PARTITION_LINGER_MICROS", OFF.lingerMicros),
                (int) ServerEnv.envLong("wiggle.partition.mailboxMax", "WIGGLE_PARTITION_MAILBOX_MAX", OFF.mailboxMax),
                variant == null || variant.isBlank() ? OFF.variant : parseVariant(variant));
    }

    static Variant parseVariant(String raw) {
        String v = raw.trim().toUpperCase(Locale.ROOT);
        if (v.equals("C2")) {
            throw new IllegalArgumentException("WIGGLE_PARTITION_VARIANT=c2 reads the instance without its row "
                    + "lock, which is only sound under the ownership fence; this build has no fence. Use c0, c1 or b1.");
        }
        try {
            return Variant.valueOf(v);
        } catch (IllegalArgumentException e) {
            throw new IllegalArgumentException("WIGGLE_PARTITION_VARIANT is c0, c1 or b1, not '" + raw + "'");
        }
    }
}
