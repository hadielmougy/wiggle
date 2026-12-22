package com.wiggle.server.engine;

import com.wiggle.server.engine.WorkflowEngine.Run;
import com.wiggle.server.engine.WorkflowEngine.RunResult;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicLongArray;
import java.util.concurrent.locks.LockSupport;
import java.util.function.Predicate;

/**
 * One in-memory mailbox per (shard, partition), each drained by at most one thread at a time, so the
 * reports of one partition are applied in arrival order and never contend with each other for an
 * instance lock. A mailbox with nothing in it holds no thread.
 */
final class ReportMailboxes {

    private static final System.Logger LOG = System.getLogger(ReportMailboxes.class.getName());

    /** One report waiting in a mailbox, answered once the batch that applied it has committed. */
    record Command(Run run, Predicate<String> queues, CompletableFuture<RunResult> answer) { }

    /** Applies one batch of one partition on {@code shard}, answering every command's task id. */
    @FunctionalInterface
    interface Applier {
        Map<String, RunResult> apply(int shard, List<Command> batch);
    }

    /** Batch sizes are counted in these buckets: 1, 2-4, 5-16, 17-64, 65 and over. */
    private static final int[] BUCKET_FLOORS = {1, 2, 5, 17, 65};

    private final Partitioning config;
    private final Applier applier;
    private final Map<Long, Mailbox> boxes = new ConcurrentHashMap<>();

    private final AtomicLong batches = new AtomicLong();
    private final AtomicLong commands = new AtomicLong();
    private final AtomicLong overflows = new AtomicLong();
    private final AtomicInteger largest = new AtomicInteger();
    private final AtomicLongArray buckets = new AtomicLongArray(BUCKET_FLOORS.length);

    ReportMailboxes(Partitioning config, Applier applier) {
        this.config = config;
        this.applier = applier;
    }

    /** Queues {@code run} on its partition's mailbox; null when that mailbox is full. */
    CompletableFuture<RunResult> offer(int shard, int partition, Run run, Predicate<String> queues) {
        Mailbox box = boxes.computeIfAbsent(((long) shard << 32) | (partition & 0xffffffffL), k -> new Mailbox(shard));
        Command c = new Command(run, queues, new CompletableFuture<>());
        if (!box.offer(c)) {
            overflows.incrementAndGet();
            return null;
        }
        return c.answer();
    }

    /** Logs, every {@code everyMillis}, what the mailboxes did since the last line, when they did anything. */
    void startLogging(long everyMillis) {
        Thread.ofVirtual().name("partition-mailbox-stats").start(() -> {
            Stats last = stats();
            while (!Thread.currentThread().isInterrupted()) {
                try {
                    Thread.sleep(everyMillis);
                } catch (InterruptedException e) {
                    return;
                }
                Stats now = stats();
                Stats delta = now.since(last);
                last = now;
                if (delta.batches() > 0 || delta.overflows() > 0) {
                    LOG.log(System.Logger.Level.INFO, () -> "partition mailboxes, last " + everyMillis / 1000 + " s: " + delta);
                }
            }
        });
    }

    /** What the mailboxes have done since this node started. */
    Stats stats() {
        long[] b = new long[BUCKET_FLOORS.length];
        for (int i = 0; i < b.length; i++) b[i] = buckets.get(i);
        return new Stats(batches.get(), commands.get(), largest.get(), overflows.get(), b);
    }

    /**
     * @param batches   batches applied
     * @param commands  commands those batches held
     * @param largest   the most commands one batch held
     * @param overflows reports that found their mailbox full and took the locked path
     * @param sizes     batch counts by size: 1, 2-4, 5-16, 17-64, 65 and over
     */
    record Stats(long batches, long commands, int largest, long overflows, long[] sizes) {
        double meanBatch() {
            return batches == 0 ? 0 : (double) commands / batches;
        }

        Stats since(Stats earlier) {
            long[] d = new long[sizes.length];
            for (int i = 0; i < d.length; i++) d[i] = sizes[i] - earlier.sizes[i];
            return new Stats(batches - earlier.batches, commands - earlier.commands, largest,
                    overflows - earlier.overflows, d);
        }

        @Override public String toString() {
            return String.format(java.util.Locale.ROOT,
                    "%d batches, %d reports (mean %.2f, largest %d), sizes 1:%d 2-4:%d 5-16:%d 17-64:%d 65+:%d, overflow %d",
                    batches, commands, meanBatch(), largest, sizes[0], sizes[1], sizes[2], sizes[3], sizes[4], overflows);
        }
    }

    private void count(int size) {
        batches.incrementAndGet();
        commands.addAndGet(size);
        largest.accumulateAndGet(size, Math::max);
        for (int i = BUCKET_FLOORS.length - 1; i >= 0; i--) {
            if (size >= BUCKET_FLOORS[i]) { buckets.incrementAndGet(i); break; }
        }
    }

    private final class Mailbox {

        private final int shard;
        private final ConcurrentLinkedQueue<Command> queue = new ConcurrentLinkedQueue<>();
        private final AtomicInteger size = new AtomicInteger();
        private final AtomicBoolean draining = new AtomicBoolean();

        Mailbox(int shard) {
            this.shard = shard;
        }

        boolean offer(Command c) {
            if (size.incrementAndGet() > config.mailboxMax()) {
                size.decrementAndGet();
                return false;
            }
            queue.add(c);
            if (draining.compareAndSet(false, true)) Thread.ofVirtual().name("partition-mailbox").start(this::drain);
            return true;
        }

        private void drain() {
            while (true) {
                List<Command> batch = take();
                if (!batch.isEmpty()) {
                    apply(batch);
                    continue;
                }
                draining.set(false);
                // A command queued after the last poll and before the flag dropped found the flag
                // still set and started no thread; this one carries on for it.
                if (queue.isEmpty() || !draining.compareAndSet(false, true)) return;
            }
        }

        private List<Command> take() {
            List<Command> batch = new ArrayList<>();
            poll(batch);
            if (batch.isEmpty() || config.lingerMicros() == 0) return batch;
            long deadline = System.nanoTime() + config.lingerMicros() * 1_000;
            while (batch.size() < config.batchMax() && System.nanoTime() < deadline) {
                if (!poll(batch)) LockSupport.parkNanos(Math.min(50_000, deadline - System.nanoTime()));
            }
            return batch;
        }

        /** Moves queued commands into {@code batch} up to the batch limit; whether it moved any. */
        private boolean poll(List<Command> batch) {
            boolean moved = false;
            Command c;
            while (batch.size() < config.batchMax() && (c = queue.poll()) != null) {
                size.decrementAndGet();
                batch.add(c);
                moved = true;
            }
            return moved;
        }

        private void apply(List<Command> batch) {
            count(batch.size());
            Map<String, RunResult> results;
            try {
                results = applier.apply(shard, batch);
            } catch (Throwable t) {
                LOG.log(System.Logger.Level.WARNING, () -> "partition batch of " + batch.size() + " failed: " + t);
                for (Command c : batch) c.answer().completeExceptionally(t);
                return;
            }
            for (Command c : batch) {
                RunResult r = results.get(c.run().startTaskId());
                c.answer().complete(r != null ? r
                        : new RunResult(null, 500, "no answer for run " + c.run().startTaskId()));
            }
        }
    }
}
