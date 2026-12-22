package com.wiggle.core;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.OptionalInt;

import static org.junit.jupiter.api.Assertions.*;

/** The partition segment of spec chapter 87: {@code {prefix}.s{shard}.p{partition}.{rest}}. */
class PartitionedIdsTest {

    @Test @DisplayName("a partitioned id carries its shard and its partition")
    void formatAndRead() {
        String id = ShardIds.format("wfi", 3, 17, "01k6abc");
        assertEquals("wfi.s3.p17.01k6abc", id);
        assertEquals(OptionalInt.of(3), ShardIds.shardOf(id));
        assertEquals(OptionalInt.of(17), ShardIds.partitionOf(id));
    }

    @Test @DisplayName("an unpartitioned id reads as before and carries no partition")
    void unpartitioned() {
        assertEquals(OptionalInt.of(3), ShardIds.shardOf("wfi.s3.01k6abc"));
        assertEquals(OptionalInt.empty(), ShardIds.partitionOf("wfi.s3.01k6abc"));
        assertEquals(OptionalInt.empty(), ShardIds.partitionOf("wfi_01k6abc"));
        assertEquals(OptionalInt.empty(), ShardIds.partitionOf(null));
        assertEquals("wfi.s3.01k6abc", ShardIds.format("wfi", 3, "01k6abc"));
    }

    @Test @DisplayName("a malformed partition segment is not a partitioned id")
    void malformed() {
        assertEquals(OptionalInt.empty(), ShardIds.shardOf("wfi.s3.p01.x"));
        assertEquals(OptionalInt.empty(), ShardIds.shardOf("wfi.s3.p.x"));
        assertEquals(OptionalInt.empty(), ShardIds.partitionOf("wfi.s3.p-1.x"));
    }

    @Test @DisplayName("an id moved onto a partition keeps its prefix, shard and last segment")
    void withPartition() {
        assertEquals("wfi.s2.p5.01k6abc", ShardIds.withPartition("wfi.s2.01k6abc", 5));
        assertEquals("wfi.s2.p6.01k6abc", ShardIds.withPartition("wfi.s2.p5.01k6abc", 6));
        assertThrows(IllegalArgumentException.class, () -> ShardIds.withPartition("wfi_01k6abc", 1));
        assertThrows(IllegalArgumentException.class, () -> ShardIds.withPartition("wfi.s2.x", -1));
    }

    @Test @DisplayName("a derived id inherits its owner's shard and partition")
    void inherit() {
        String token = ShardIds.inherit("tok", "wfi.s4.p9.01k6abc");
        assertEquals(OptionalInt.of(4), ShardIds.shardOf(token));
        assertEquals(OptionalInt.of(9), ShardIds.partitionOf(token));
        assertTrue(token.startsWith("tok.s4.p9."), token);
        assertEquals(OptionalInt.empty(), ShardIds.partitionOf(ShardIds.inherit("tok", "wfi.s4.01k6abc")));
    }
}
