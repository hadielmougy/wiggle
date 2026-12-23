package com.wiggle.server.engine;

import com.wiggle.client.flow.FlowSpec;
import com.wiggle.client.flow.Wiggle;
import com.wiggle.core.Ids;
import com.wiggle.core.InstanceView;
import com.wiggle.core.ShardIds;
import com.wiggle.core.TaskActivation;
import com.wiggle.jdbc.JdbcStorage;
import com.wiggle.postgres.H2Dialect;
import com.wiggle.server.auth.Scope;
import com.wiggle.server.engine.WorkflowEngine.Run;
import com.wiggle.server.engine.WorkflowEngine.RunResult;
import com.wiggle.server.engine.WorkflowEngine.StepInput;
import com.wiggle.server.store.Rows;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Reports of partitioned instances through the command backlog (spec chapter 87 §4, variant B1):
 * every report is a {@code wf_command} row, applied by its partition's loop and answered from the
 * done row; a rejected report is answered with its rejection; rows left pending by an earlier
 * process are applied; an instance minted before partitioning keeps the locked path.
 */
class BacklogReportTest {

    private static final String WORKER = "backlog-w1";
    private static final int PARTITIONS = 16;

    interface ForkSteps {
        Map<String, Object> a(Map<String, Object> ctx);
        Map<String, Object> b(Map<String, Object> ctx);
        Map<String, Object> merge(Map<String, Object> a, Map<String, Object> b);
    }

    private JdbcStorage storage;
    /** The test's wire form: a payload is a key into this map. */
    private final Map<String, Run> wire = new ConcurrentHashMap<>();

    /** A fresh, migrated store of the dialect under test. */
    protected JdbcStorage storage() {
        return new JdbcStorage("jdbc:h2:mem:backlog-" + System.nanoTime() + ";MODE=PostgreSQL;DB_CLOSE_DELAY=-1",
                "sa", "", 8, new H2Dialect());
    }

    @BeforeEach void open() {
        storage = storage();
        storage.migrate();
    }

    @AfterEach void close() {
        storage.close();
    }

    private WorkflowEngine engine() {
        return new WorkflowEngine(storage, new DefinitionRegistry(storage), 30_000, InstanceIds.onShard(0),
                new Partitioning(PARTITIONS, 64, 0, 4096, Partitioning.Variant.B1),
                payload -> wire.get(new String(payload, StandardCharsets.UTF_8)));
    }

    private byte[] encode(Run run) {
        String key = UUID.randomUUID().toString();
        wire.put(key, run);
        return key.getBytes(StandardCharsets.UTF_8);
    }

    private Map<String, RunResult> report(WorkflowEngine engine, List<Run> runs) {
        return engine.report(runs, runs.stream().map(this::encode).toList(), null);
    }

    @SuppressWarnings({"unchecked", "rawtypes"})
    private static FlowSpec forked(WorkflowEngine engine) {
        FlowSpec flow = FlowSpec.define("backlog-fork-" + Ids.next("wf"), 1, Map.class, ForkSteps.class, (f, s) -> {
            var a = f.thenApply(s::a);
            var b = f.thenApply(s::b);
            return Wiggle.allOf(a, b).combine(s::merge);
        });
        engine.register(flow.definition());
        return flow;
    }

    private static Run run(TaskActivation task, String leaseOwner) {
        return new Run(task.taskId(), leaseOwner, List.of(new StepInput(task.nodeId(), Map.of(), null)), false);
    }

    private static List<TaskActivation> poll(WorkflowEngine engine, FlowSpec flow, int max) {
        return engine.poll(WORKER, flow.definition().workerQueues(), max, null);
    }

    private void drain(WorkflowEngine engine, FlowSpec flow) {
        for (List<TaskActivation> ready = poll(engine, flow, 10); !ready.isEmpty(); ready = poll(engine, flow, 10)) {
            for (TaskActivation t : ready) {
                report(engine, List.of(run(t, WORKER)))
                        .forEach((id, r) -> assertTrue(r.ok(), id + ": " + r.errorStatus() + " " + r.error()));
            }
        }
    }

    private static String status(WorkflowEngine engine, String id) {
        return engine.instance(id).map(InstanceView::status).orElseThrow();
    }

    private int pending() {
        return storage.inTx(tx -> {
            int n = 0;
            for (int p = 0; p < PARTITIONS; p++) n += tx.pendingCommands(p, 0, 1_000).size();
            return n;
        });
    }

    @Test @DisplayName("the two arms of a fork reported together are applied from the backlog and the instance completes")
    void forkArmsThroughTheBacklog() {
        WorkflowEngine engine = engine();
        FlowSpec flow = forked(engine);
        String id = engine.start(flow.name(), flow.version(), Map.of(), null);
        List<TaskActivation> arms = poll(engine, flow, 10);
        assertEquals(2, arms.size(), "both arms ready at once");

        report(engine, arms.stream().map(t -> run(t, WORKER)).toList())
                .forEach((task, r) -> assertTrue(r.ok(), task + ": " + r.error()));
        drain(engine, flow);

        assertEquals("COMPLETED", status(engine, id));
        CommandBacklog.Stats stats = engine.backlogStats();
        assertEquals(3, stats.commands(), stats.toString());
        assertEquals(0, pending(), "every row is done");
    }

    @Test @DisplayName("a report the engine rejects is answered with its rejection; the other arm is applied")
    void aRejectedReportFailsAlone() {
        WorkflowEngine engine = engine();
        FlowSpec flow = forked(engine);
        String id = engine.start(flow.name(), flow.version(), Map.of(), null);
        List<TaskActivation> arms = poll(engine, flow, 10);

        Map<String, RunResult> results = report(engine, List.of(run(arms.get(0), WORKER), run(arms.get(1), "someone-else")));
        assertTrue(results.get(arms.get(0).taskId()).ok());
        RunResult refused = results.get(arms.get(1).taskId());
        assertFalse(refused.ok());
        assertEquals(409, refused.errorStatus(), refused.error());

        report(engine, List.of(run(arms.get(1), WORKER))).values().forEach(r -> assertTrue(r.ok(), r.error()));
        drain(engine, flow);
        assertEquals("COMPLETED", status(engine, id));
        assertEquals(0, pending());
    }

    @Test @DisplayName("reports from many threads at once all land, and the instances all complete")
    void concurrentReports() throws Exception {
        WorkflowEngine engine = engine();
        FlowSpec flow = forked(engine);
        List<String> ids = new ArrayList<>();
        for (int i = 0; i < 40; i++) ids.add(engine.start(flow.name(), flow.version(), Map.of(), null));

        for (List<TaskActivation> ready = poll(engine, flow, 200); !ready.isEmpty(); ready = poll(engine, flow, 200)) {
            List<Thread> threads = new ArrayList<>();
            List<RunResult> failures = Collections.synchronizedList(new ArrayList<>());
            for (TaskActivation t : ready) {
                threads.add(Thread.ofVirtual().start(() -> report(engine, List.of(run(t, WORKER))).values().stream()
                        .filter(r -> !r.ok()).forEach(failures::add)));
            }
            for (Thread t : threads) t.join();
            assertEquals(List.of(), failures);
        }
        for (String id : ids) assertEquals("COMPLETED", status(engine, id), id);
        CommandBacklog.Stats stats = engine.backlogStats();
        assertEquals(120, stats.commands(), stats.toString());
        assertTrue(stats.insertedRows() == 120 && stats.inserts() <= 120, stats.toString());
    }

    @Test @DisplayName("rows an earlier process left pending are applied by the next one's sweep")
    void pendingRowsAreRecovered() throws Exception {
        WorkflowEngine first = new WorkflowEngine(storage, new DefinitionRegistry(storage), 30_000, InstanceIds.onShard(0),
                new Partitioning(PARTITIONS, 64, 0, 4096, Partitioning.Variant.C1));
        FlowSpec flow = forked(first);
        String id = first.start(flow.name(), flow.version(), Map.of(), null);
        List<TaskActivation> arms = poll(first, flow, 10);
        int partition = ShardIds.partitionOf(id).orElseThrow();
        storage.inTx(tx -> {
            List<Rows.Command> rows = new ArrayList<>();
            for (TaskActivation t : arms) {
                rows.add(new Rows.Command(UUID.randomUUID().toString(), partition, t.taskId(),
                        CommandBacklog.KIND_REPORT, "gone", encode(run(t, WORKER)), null));
            }
            tx.insertCommands(rows);
            return null;
        });

        WorkflowEngine next = engine();
        long deadline = System.currentTimeMillis() + 10_000;
        while (pending() > 0 && System.currentTimeMillis() < deadline) Thread.sleep(20);
        assertEquals(0, pending(), "the sweep applied both rows");
        drain(next, flow);
        assertEquals("COMPLETED", status(next, id));
    }

    @Test @DisplayName("a row applied by a later process is held to the queue filter it was submitted under")
    void aRecoveredRowKeepsItsQueueFilter() throws Exception {
        WorkflowEngine first = new WorkflowEngine(storage, new DefinitionRegistry(storage), 30_000, InstanceIds.onShard(0),
                new Partitioning(PARTITIONS, 64, 0, 4096, Partitioning.Variant.C1));
        FlowSpec flow = forked(first);
        String id = first.start(flow.name(), flow.version(), Map.of(), null);
        List<TaskActivation> arms = poll(first, flow, 10);
        int partition = ShardIds.partitionOf(id).orElseThrow();
        Scope served = Scope.of(flow.definition().workerQueues());
        String outside = UUID.randomUUID().toString();
        String inside = UUID.randomUUID().toString();
        storage.inTx(tx -> {
            tx.insertCommands(List.of(
                    new Rows.Command(outside, partition, arms.get(0).taskId(), CommandBacklog.KIND_REPORT, "gone",
                            encode(run(arms.get(0), WORKER)), CommandBacklog.encodeQueues(Scope.of("another-queue"))),
                    new Rows.Command(inside, partition, arms.get(1).taskId(), CommandBacklog.KIND_REPORT, "gone",
                            encode(run(arms.get(1), WORKER)), CommandBacklog.encodeQueues(served))));
            return null;
        });

        engine();
        long deadline = System.currentTimeMillis() + 10_000;
        while (pending() > 0 && System.currentTimeMillis() < deadline) Thread.sleep(20);
        assertEquals(0, pending(), "the sweep applied both rows");
        Map<String, byte[]> done = storage.inTx(tx -> tx.doneCommands(List.of(outside, inside)));
        RunResult refused = CommandBacklog.decodeResult(done.get(outside));
        assertFalse(refused.ok(), "a task outside the stored filter is not the caller's to report");
        assertEquals(404, refused.errorStatus(), refused.error());
        assertTrue(CommandBacklog.decodeResult(done.get(inside)).ok(), "the one inside it is applied");
    }

    @Test @DisplayName("a report outside the caller's queues is refused through the backlog, as on the locked path")
    void aReportOutsideTheCallersQueuesIsRefused() {
        WorkflowEngine engine = engine();
        FlowSpec flow = forked(engine);
        engine.start(flow.name(), flow.version(), Map.of(), null);
        TaskActivation arm = poll(engine, flow, 10).getFirst();
        Run r = run(arm, WORKER);
        RunResult refused = engine.report(List.of(r), List.of(encode(r)), Scope.of("another-queue")).get(arm.taskId());
        assertFalse(refused.ok());
        assertEquals(404, refused.errorStatus(), refused.error());
        RunResult applied = engine.report(List.of(r), List.of(encode(r)), Scope.of(flow.definition().workerQueues())).get(arm.taskId());
        assertTrue(applied.ok(), applied.error());
    }

    @Test @DisplayName("a queue filter is stored as names and prefixes and read back unchanged; one that cannot be stored is refused")
    void queueFiltersRoundTrip() {
        Scope scope = Scope.parse(List.of("orders", "acme.*"));
        assertEquals(scope, CommandBacklog.decodeQueues(CommandBacklog.encodeQueues(scope)));
        assertNull(CommandBacklog.encodeQueues(null));
        assertNull(CommandBacklog.encodeQueues(Scope.ALL), "every queue is stored as no filter");
        assertNull(CommandBacklog.decodeQueues(null));
        assertThrows(IllegalArgumentException.class, () -> CommandBacklog.encodeQueues(q -> true));
    }

    @Test @DisplayName("an instance minted before partitioning keeps the locked path")
    void aLegacyInstanceIsReportedUnderTheLock() {
        WorkflowEngine before = new WorkflowEngine(storage, new DefinitionRegistry(storage), 30_000);
        FlowSpec flow = forked(before);
        String id = before.start(flow.name(), flow.version(), Map.of(), null);
        assertTrue(ShardIds.partitionOf(id).isEmpty());

        WorkflowEngine engine = engine();
        drain(engine, flow);
        assertEquals("COMPLETED", status(engine, id));
        assertEquals(0, engine.backlogStats().batches(), "nothing went through the backlog");
    }

    @Test @DisplayName("a result is stored and read back unchanged, applied or rejected")
    void resultsRoundTrip() {
        RunResult applied = RunResult.of(new ReportOutcome("RUNNING", 123L, "t.s0.p3.x"));
        assertEquals(applied, CommandBacklog.decodeResult(CommandBacklog.encodeResult(applied)));
        RunResult stopped = RunResult.of(new ReportOutcome("COMPLETED", 0, null));
        assertEquals(stopped, CommandBacklog.decodeResult(CommandBacklog.encodeResult(stopped)));
        RunResult rejected = new RunResult(null, 409, "lease is held by someone-else");
        assertEquals(rejected, CommandBacklog.decodeResult(CommandBacklog.encodeResult(rejected)));
    }

    @Test @DisplayName("b1 without a run decoder is refused")
    void b1NeedsADecoder() {
        assertEquals(Partitioning.Variant.B1, Partitioning.parseVariant("b1"));
        assertThrows(IllegalArgumentException.class, () -> new WorkflowEngine(storage, new DefinitionRegistry(storage),
                30_000, InstanceIds.onShard(0), new Partitioning(PARTITIONS, 64, 0, 4096, Partitioning.Variant.B1)));
    }
}
