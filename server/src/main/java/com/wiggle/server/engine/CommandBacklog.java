package com.wiggle.server.engine;

import com.wiggle.core.Json;
import com.wiggle.core.ShardIds;
import com.wiggle.server.auth.Scope;
import com.wiggle.server.engine.WorkflowEngine.RunResult;
import com.wiggle.server.store.BufferedTx;
import com.wiggle.server.store.Rows;
import com.wiggle.server.store.StorageException;
import com.wiggle.server.store.Rows.Token;
import com.wiggle.server.store.Tx;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Predicate;

/**
 * The command backlog of spec chapter 87 §4 on one node that owns every partition (variant B1): a
 * command is inserted into {@code wf_command}, the partition's apply loop reads its pending rows in
 * {@code seq} order and applies them in one transaction that also marks them done, and the waiting
 * caller is answered from the done rows. Inserts arriving while one is in flight for the same shard
 * go out together, one at a time per shard, so a shard's rows commit in {@code seq} order and each loop
 * reads past the highest {@code seq} it has seen; it reads from the lowest pending row on start, once a
 * minute and after an unknown commit outcome. Wake-ups between the two halves are in memory, with a
 * periodic sweep that also picks up rows left by an earlier run. The same sweep reads the due timers,
 * retries, signal deadlines and expired leases of every partition and hands each partition's to its
 * loop, which applies them between its batches (spec chapter 87 §7).
 */
final class CommandBacklog {

    private static final System.Logger LOG = System.getLogger(CommandBacklog.class.getName());

    static final int KIND_REPORT = 1;
    static final int KIND_FAIL = 2;
    static final int KIND_SIGNAL = 3;
    static final int KIND_CANCEL = 4;

    /** How often each partition's loop reads its pending rows from the start, past its watermark. */
    private static final long RESCAN_MILLIS = 60_000;

    /** The engine's side: what a command and a due token do. */
    interface Applier {
        /** Applies one command inside {@code tx} and returns its result; a throw rolls the batch back. */
        byte[] apply(Tx tx, Rows.PendingCommand row, Predicate<String> queues);

        /** The due tokens of {@code partitions}, at most {@code max} of each kind, read in {@code tx}. */
        List<Token> due(Tx tx, List<Integer> partitions, int max);

        /** Acts on one due token inside {@code tx}; one that is no longer due is left alone. */
        void sweep(Tx tx, Token due);
    }

    /** Backlog settings, from the environment. */
    record Settings(int batchMax, int insertMax, long pollMillis, long retentionMillis) {

        static Settings fromEnvironment(Partitioning partitioning) {
            return new Settings(partitioning.batchMax(),
                    (int) ServerEnv.envLong("wiggle.command.insertMax", "WIGGLE_COMMAND_INSERT_MAX", 256),
                    ServerEnv.envLong("wiggle.command.pollMillis", "WIGGLE_COMMAND_POLL_MILLIS", 1_000),
                    ServerEnv.envLong("wiggle.command.retentionMillis", "WIGGLE_COMMAND_RETENTION_MILLIS", 60_000));
        }
    }

    /** Counters since the backlog started. */
    record Stats(long batches, long commands, int largest, long inserts, long insertedRows, long swept) { }

    private final Transactions transactions;
    private final List<Integer> shards;
    private final int partitions;
    private final Settings settings;
    private final Applier applier;
    private final String node = "node-" + UUID.randomUUID();

    private final Map<String, CompletableFuture<byte[]>> waiting = new ConcurrentHashMap<>();
    private final Map<Integer, Intake> intakes = new ConcurrentHashMap<>();
    private final Map<Long, Owner> owners = new ConcurrentHashMap<>();

    private final AtomicLong batches = new AtomicLong();
    private final AtomicLong commands = new AtomicLong();
    private final AtomicInteger largest = new AtomicInteger();
    private final AtomicLong inserts = new AtomicLong();
    private final AtomicLong insertedRows = new AtomicLong();
    private final AtomicLong swept = new AtomicLong();

    CommandBacklog(Transactions transactions, List<Integer> shards, int partitions, Settings settings,
                   Applier applier) {
        this.transactions = transactions;
        this.shards = List.copyOf(shards);
        this.partitions = partitions;
        this.settings = settings;
        this.applier = applier;
    }

    /** Starts the periodic sweep and the 10 s stats log. */
    CommandBacklog start() {
        Thread.ofPlatform().daemon().name("wiggle-command-sweep").start(this::sweepLoop);
        Thread.ofPlatform().daemon().name("wiggle-command-stats").start(this::logLoop);
        return this;
    }

    Stats stats() {
        return new Stats(batches.get(), commands.get(), largest.get(), inserts.get(), insertedRows.get(),
                swept.get());
    }

    /**
     * Records {@code payload} as a pending command of {@code kind} for {@code id}, a partitioned
     * instance or task; the answer completes with the command's result once it is applied, by this
     * process or a later one, under {@code queues}: null, or a {@link Scope}, which the row records.
     */
    CompletableFuture<byte[]> submit(String id, int kind, byte[] payload, Predicate<String> queues) {
        byte[] filter = encodeQueues(queues);
        int shard = transactions.shardOf(id);
        int partition = ShardIds.partitionOf(id).orElseThrow(() -> new IllegalArgumentException("unpartitioned id " + id));
        String requestId = UUID.randomUUID().toString();
        CompletableFuture<byte[]> answer = new CompletableFuture<>();
        waiting.put(requestId, answer);
        intakes.computeIfAbsent(shard, Intake::new)
                .offer(new Rows.Command(requestId, partition, id, kind, node, payload, filter));
        return answer;
    }

    private Owner owner(int shard, int partition) {
        return owners.computeIfAbsent(((long) shard << 32) | (partition & 0xffffffffL), k -> new Owner(shard, partition));
    }

    private void sweepLoop() {
        long lastRetention = 0;
        long lastRescan = 0;
        while (true) {
            try {
                long now = System.currentTimeMillis();
                boolean rescan = now - lastRescan >= RESCAN_MILLIS;
                if (rescan) lastRescan = now;
                for (int shard : shards) {
                    for (int p = 0; p < partitions; p++) {
                        if (rescan) owner(shard, p).rescan();
                        else owner(shard, p).kick();
                    }
                }
                for (int shard : shards) handOutDue(shard);
                if (now - lastRetention >= 1_000) {
                    lastRetention = now;
                    for (int shard : shards) {
                        for (int p = 0; p < partitions; p++) {
                            int partition = p;
                            transactions.readShard(shard, tx -> tx.deleteDoneCommands(partition,
                                    now - settings.retentionMillis(), 10_000));
                        }
                    }
                }
            } catch (RuntimeException e) {
                LOG.log(System.Logger.Level.WARNING, () -> "command backlog sweep failed: " + e);
            }
            try {
                Thread.sleep(settings.pollMillis());
            } catch (InterruptedException e) {
                return;
            }
        }
    }

    private List<Integer> allPartitions() {
        List<Integer> all = new ArrayList<>(partitions);
        for (int p = 0; p < partitions; p++) all.add(p);
        return all;
    }

    /** Reads the shard's due tokens and hands each partition's to its loop. */
    private void handOutDue(int shard) {
        List<Token> due = transactions.readShard(shard, tx -> applier.due(tx, allPartitions(), settings.batchMax()));
        Map<Integer, List<Token>> byPartition = new LinkedHashMap<>();
        for (Token t : due) {
            ShardIds.partitionOf(t.instanceId)
                    .ifPresent(p -> byPartition.computeIfAbsent(p, k -> new ArrayList<>()).add(t));
        }
        byPartition.forEach((p, tokens) -> owner(shard, p).due(tokens));
    }

    private void logLoop() {
        Stats last = stats();
        while (true) {
            try {
                Thread.sleep(10_000);
            } catch (InterruptedException e) {
                return;
            }
            Stats now = stats();
            long b = now.batches() - last.batches();
            long c = now.commands() - last.commands();
            long i = now.inserts() - last.inserts();
            long r = now.insertedRows() - last.insertedRows();
            long sw = now.swept() - last.swept();
            if (b > 0 || i > 0 || sw > 0) {
                LOG.log(System.Logger.Level.INFO, () -> String.format(
                        "command backlog, last 10 s: %d batches, %d commands (mean %.2f, largest %d), "
                                + "%d inserts (mean %.2f rows), %d swept, waiting %d",
                        b, c, b == 0 ? 0.0 : (double) c / b, now.largest(), i, i == 0 ? 0.0 : (double) r / i,
                        sw, waiting.size()));
            }
            last = now;
        }
    }

    private void count(int size) {
        batches.incrementAndGet();
        commands.addAndGet(size);
        largest.accumulateAndGet(size, Math::max);
    }

    /** Answers those of {@code ids} that are done and still waited on here. */
    private void answer(int shard, Set<String> ids) {
        List<String> mine = new ArrayList<>();
        for (String id : ids) if (waiting.containsKey(id)) mine.add(id);
        if (mine.isEmpty()) return;
        Map<String, byte[]> done = transactions.readShard(shard, tx -> tx.doneCommands(mine));
        done.forEach((id, result) -> {
            CompletableFuture<byte[]> w = waiting.remove(id);
            if (w != null) w.complete(result);
        });
    }

    /** A row's queue filter as {@link #submit} stored it: null for every queue, else a {@link Scope}. */
    static byte[] encodeQueues(Predicate<String> queues) {
        if (queues == null) return null;
        if (!(queues instanceof Scope scope)) {
            throw new IllegalArgumentException("a backlog command's queue filter must be a Scope: " + queues);
        }
        if (scope.all()) return null;
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("n", new TreeSet<>(scope.names()).stream().toList());
        m.put("p", new TreeSet<>(scope.prefixes()).stream().toList());
        return Json.write(m).getBytes(StandardCharsets.UTF_8);
    }

    static Predicate<String> decodeQueues(byte[] bytes) {
        if (bytes == null) return null;
        Map<String, Object> m = decodeMap(bytes);
        return new Scope(false, strings(m.get("n")), strings(m.get("p")));
    }

    private static Set<String> strings(Object o) {
        Set<String> out = new LinkedHashSet<>();
        if (o instanceof List<?> l) for (Object e : l) out.add(String.valueOf(e));
        return out;
    }

    /** The result a command that threw {@code e} is marked done with. */
    static byte[] encodeError(RuntimeException e) {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("e", e instanceof EngineException ee ? ee.statusCode() : 500);
        m.put("m", e instanceof EngineException ? e.getMessage() : e.toString());
        return Json.write(m).getBytes(StandardCharsets.UTF_8);
    }

    static byte[] encodeResult(Map<String, Object> m) {
        return Json.write(m).getBytes(StandardCharsets.UTF_8);
    }

    static Map<String, Object> decodeMap(byte[] bytes) {
        return Json.parseObject(new String(bytes, StandardCharsets.UTF_8));
    }

    /** {@code result}, or the engine error it records. */
    static Map<String, Object> requireOk(byte[] result) {
        Map<String, Object> m = decodeMap(result);
        if (m.containsKey("e")) throw new EngineException((int) Json.num(m, "e", 500), Json.str(m, "m", null));
        return m;
    }

    static byte[] encodeResult(RunResult r) {
        Map<String, Object> m = new LinkedHashMap<>();
        if (r.ok()) {
            m.put("s", r.outcome().instanceStatus());
            m.put("l", r.outcome().leaseExpiresAt());
            if (r.outcome().nextTaskId() != null) m.put("n", r.outcome().nextTaskId());
        } else {
            m.put("e", r.errorStatus());
            m.put("m", r.error());
        }
        return Json.write(m).getBytes(StandardCharsets.UTF_8);
    }

    static RunResult decodeResult(byte[] bytes) {
        Map<String, Object> m = decodeMap(bytes);
        if (m.containsKey("e")) {
            return new RunResult(null, (int) Json.num(m, "e", 500), Json.str(m, "m", null));
        }
        return RunResult.of(new ReportOutcome(Json.str(m, "s", null), Json.num(m, "l", 0), Json.str(m, "n", null)));
    }

    /** One shard's inserts: whatever queued while the previous insert was in flight goes out as one. */
    private final class Intake {
        private final int shard;
        private final ConcurrentLinkedQueue<Rows.Command> queue = new ConcurrentLinkedQueue<>();
        private final AtomicBoolean draining = new AtomicBoolean();

        Intake(int shard) {
            this.shard = shard;
        }

        void offer(Rows.Command c) {
            queue.add(c);
            if (draining.compareAndSet(false, true)) Thread.ofVirtual().start(this::drain);
        }

        private void drain() {
            while (true) {
                List<Rows.Command> group = new ArrayList<>();
                Rows.Command c;
                while (group.size() < settings.insertMax() && (c = queue.poll()) != null) group.add(c);
                if (group.isEmpty()) {
                    draining.set(false);
                    if (queue.isEmpty() || !draining.compareAndSet(false, true)) return;
                    continue;
                }
                try {
                    transactions.readShard(shard, tx -> {
                        tx.insertCommands(group);
                        return null;
                    });
                } catch (RuntimeException e) {
                    LOG.log(System.Logger.Level.WARNING, () -> "command insert of " + group.size() + " failed: " + e);
                    for (Rows.Command g : group) {
                        CompletableFuture<byte[]> w = waiting.remove(g.id());
                        if (w != null) w.completeExceptionally(e);
                    }
                    continue;
                }
                inserts.incrementAndGet();
                insertedRows.addAndGet(group.size());
                Set<Integer> touched = new LinkedHashSet<>();
                for (Rows.Command g : group) touched.add(g.partition());
                for (int p : touched) owner(shard, p).kick();
            }
        }
    }

    /** One partition's apply loop: at most one batch at a time, pending rows in {@code seq} order. */
    private final class Owner {
        private final int shard;
        private final int partition;
        private final AtomicBoolean running = new AtomicBoolean();
        private final AtomicBoolean dirty = new AtomicBoolean();
        private final AtomicBoolean rescan = new AtomicBoolean(true);
        /** The latest due tokens handed out and not yet acted on; a later read replaces them. */
        private final AtomicReference<List<Token>> due = new AtomicReference<>();
        /** The highest {@code seq} this loop has read; a rescan reads from the start again. Touched by the loop thread only. */
        private long watermark;

        Owner(int shard, int partition) {
            this.shard = shard;
            this.partition = partition;
        }

        /** {@link #kick}, with the next batch reading from the lowest pending row. */
        void rescan() {
            rescan.set(true);
            kick();
        }

        void due(List<Token> tokens) {
            due.set(tokens);
            kick();
        }

        void kick() {
            dirty.set(true);
            if (running.compareAndSet(false, true)) Thread.ofVirtual().start(this::loop);
        }

        private void loop() {
            while (true) {
                dirty.set(false);
                int applied;
                try {
                    applied = applyOnce();
                } catch (RuntimeException e) {
                    LOG.log(System.Logger.Level.WARNING, () -> "command batch on partition " + partition + " failed: " + e);
                    applied = 0;
                }
                List<Token> tokens = due.getAndSet(null);
                if (tokens != null) sweep(tokens);
                if (applied >= settings.batchMax() || dirty.get()) continue;
                running.set(false);
                if (!dirty.get() || !running.compareAndSet(false, true)) return;
            }
        }

        /** One batch; how many rows it read. */
        private int applyOnce() {
            List<Rows.PendingCommand> read = new ArrayList<>();
            long after = rescan.getAndSet(false) ? 0 : watermark;
            try {
                transactions.inShard(shard, raw -> {
                    read.clear();
                    read.addAll(raw.pendingCommands(partition, after, settings.batchMax()));
                    if (read.isEmpty()) return null;
                    BufferedTx tx = BufferedTx.of(raw);
                    List<Rows.CommandResult> results = new ArrayList<>(read.size());
                    for (Rows.PendingCommand row : read) {
                        results.add(new Rows.CommandResult(row.id(), applier.apply(tx, row, decodeQueues(row.queues()))));
                    }
                    tx.flush();
                    tx.completeCommands(results, System.currentTimeMillis());
                    return null;
                });
            } catch (StorageException e) {
                if (e.classification() == StorageException.Classification.AMBIGUOUS) {
                    LOG.log(System.Logger.Level.WARNING, () -> "command batch of " + read.size() + " on partition "
                            + partition + ": commit outcome unknown, reading it back (" + e + ")");
                    answer(shard, ids(read));
                    rescan.set(true);
                    dirty.set(true);
                    return 0;
                }
                replaySingly(read);
                if (!read.isEmpty()) watermark = Math.max(watermark, read.getLast().seq());
                return read.size();
            } catch (RuntimeException e) {
                replaySingly(read);
                if (!read.isEmpty()) watermark = Math.max(watermark, read.getLast().seq());
                return read.size();
            }
            if (read.isEmpty()) return 0;
            watermark = Math.max(watermark, read.getLast().seq());
            count(read.size());
            answer(shard, ids(read));
            return read.size();
        }

        /** Each row in its own transaction, so a broken command fails alone and is marked with its rejection. */
        private void replaySingly(List<Rows.PendingCommand> rows) {
            if (rows.isEmpty()) return;
            LOG.log(System.Logger.Level.DEBUG, () -> "command batch of " + rows.size() + " on partition "
                    + partition + " rolled back; replaying each command in its own transaction");
            for (Rows.PendingCommand row : rows) {
                byte[] rejected = null;
                try {
                    transactions.inShard(shard, raw -> {
                        BufferedTx tx = BufferedTx.of(raw);
                        byte[] r = applier.apply(tx, row, decodeQueues(row.queues()));
                        tx.flush();
                        tx.completeCommands(List.of(new Rows.CommandResult(row.id(), r)), System.currentTimeMillis());
                        return null;
                    });
                } catch (RuntimeException e) {
                    rejected = encodeError(e);
                }
                if (rejected != null) {
                    byte[] result = rejected;
                    transactions.readShard(shard, raw -> {
                        raw.completeCommands(List.of(new Rows.CommandResult(row.id(), result)), System.currentTimeMillis());
                        return null;
                    });
                }
                count(1);
            }
            answer(shard, ids(rows));
        }

        /** Acts on {@code tokens} in one transaction; if it rolls back, on each in its own, so a broken one fails alone. */
        private void sweep(List<Token> tokens) {
            try {
                transactions.inShard(shard, raw -> {
                    BufferedTx tx = BufferedTx.of(raw);
                    for (Token t : tokens) applier.sweep(tx, t);
                    tx.flush();
                    return null;
                });
                swept.addAndGet(tokens.size());
                return;
            } catch (RuntimeException e) {
                LOG.log(System.Logger.Level.DEBUG, () -> "sweep of " + tokens.size() + " on partition " + partition
                        + " rolled back (" + e + "); acting on each token in its own transaction");
            }
            for (Token t : tokens) {
                try {
                    transactions.inShard(shard, raw -> {
                        BufferedTx tx = BufferedTx.of(raw);
                        applier.sweep(tx, t);
                        tx.flush();
                        return null;
                    });
                    swept.incrementAndGet();
                } catch (RuntimeException e) {
                    LOG.log(System.Logger.Level.WARNING, () -> "sweep of " + t.id + " on partition " + partition
                            + " failed: " + e);
                }
            }
        }
    }

    private static Set<String> ids(List<Rows.PendingCommand> rows) {
        Set<String> ids = new LinkedHashSet<>();
        for (Rows.PendingCommand r : rows) ids.add(r.id());
        return ids;
    }
}
