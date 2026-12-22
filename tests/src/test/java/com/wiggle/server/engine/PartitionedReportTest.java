package com.wiggle.server.engine;

import com.wiggle.client.flow.FlowSpec;
import com.wiggle.client.flow.Wiggle;
import com.wiggle.core.Ids;
import com.wiggle.core.InstanceView;
import com.wiggle.core.ShardIds;
import com.wiggle.core.TaskActivation;
import com.wiggle.jdbc.JdbcStorage;
import com.wiggle.jdbc.StatementLog;
import com.wiggle.postgres.H2Dialect;
import com.wiggle.server.engine.WorkflowEngine.Run;
import com.wiggle.server.engine.WorkflowEngine.RunResult;
import com.wiggle.server.engine.WorkflowEngine.StepInput;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.*;

import static com.wiggle.jdbc.StatementLog.COMMIT;
import static org.junit.jupiter.api.Assertions.*;

/**
 * Reports of partitioned instances go through their partition's mailbox (spec chapter 87, report-path
 * spike): the two arms of a fork reported together land in one batch and one commit, a report the
 * engine rejects fails alone, and an instance minted before partitioning keeps the locked path.
 */
class PartitionedReportTest {

    private static final String WORKER = "part-w1";

    interface ForkSteps {
        Map<String, Object> a(Map<String, Object> ctx);
        Map<String, Object> b(Map<String, Object> ctx);
        Map<String, Object> merge(Map<String, Object> a, Map<String, Object> b);
    }

    interface Steps {
        Map<String, Object> work(Map<String, Object> ctx);
    }

    private JdbcStorage storage;

    /** A fresh, migrated store of the dialect under test. */
    protected JdbcStorage storage() {
        return new JdbcStorage("jdbc:h2:mem:part-" + System.nanoTime() + ";MODE=PostgreSQL;DB_CLOSE_DELAY=-1",
                "sa", "", 4, new H2Dialect());
    }

    @BeforeEach void open() {
        storage = storage();
        storage.migrate();
    }

    @AfterEach void close() {
        storage.close();
    }

    private WorkflowEngine engine(Partitioning.Variant variant, long lingerMicros) {
        return new WorkflowEngine(storage, new DefinitionRegistry(storage), 30_000, InstanceIds.onShard(0),
                new Partitioning(16, 64, lingerMicros, 4096, variant));
    }

    @SuppressWarnings({"unchecked", "rawtypes"})
    private static FlowSpec forked(WorkflowEngine engine) {
        FlowSpec flow = FlowSpec.define("part-fork-" + Ids.next("wf"), 1, Map.class, ForkSteps.class, (f, s) -> {
            var a = f.thenApply(s::a);
            var b = f.thenApply(s::b);
            return Wiggle.allOf(a, b).combine(s::merge);
        });
        engine.register(flow.definition());
        return flow;
    }

    private static FlowSpec child(WorkflowEngine engine) {
        FlowSpec flow = FlowSpec.define("part-child", 1, Map.class, Steps.class, (f, s) -> f.thenApply(s::work));
        engine.register(flow.definition());
        return flow;
    }

    private static FlowSpec parent(WorkflowEngine engine) {
        FlowSpec flow = FlowSpec.define("part-parent", 1, Map.class, Steps.class, (f, s) -> f
                .thenSubFlow("delegate", "part-child", Map.class));
        engine.register(flow.definition());
        return flow;
    }

    private static Run run(TaskActivation task, String leaseOwner) {
        return new Run(task.taskId(), leaseOwner, List.of(new StepInput(task.nodeId(), Map.of(), null)), false);
    }

    private static List<TaskActivation> poll(WorkflowEngine engine, FlowSpec flow, int max) {
        return engine.poll(WORKER, flow.definition().workerQueues(), max, null);
    }

    /** Reports what is ready, one call per task as a worker does, until nothing is. */
    private static void drain(WorkflowEngine engine, FlowSpec flow) {
        for (List<TaskActivation> ready = poll(engine, flow, 10); !ready.isEmpty(); ready = poll(engine, flow, 10)) {
            for (TaskActivation t : ready) {
                engine.report(List.of(run(t, WORKER)))
                        .forEach((id, r) -> assertTrue(r.ok(), id + ": " + r.errorStatus() + " " + r.error()));
            }
        }
    }

    private static String status(WorkflowEngine engine, String id) {
        return engine.instance(id).map(InstanceView::status).orElseThrow();
    }

    @Test @DisplayName("an instance, its tokens and its sub-workflow all carry the partition it was minted on")
    void idsCarryThePartition() {
        WorkflowEngine engine = engine(Partitioning.Variant.C1, 0);
        child(engine);
        FlowSpec flow = parent(engine);
        String parent = engine.start(flow.name(), flow.version(), Map.of(), null);

        OptionalInt partition = ShardIds.partitionOf(parent);
        assertTrue(partition.isPresent(), parent);
        assertTrue(partition.getAsInt() < 16, parent);
        assertEquals(OptionalInt.of(0), ShardIds.shardOf(parent));
        engine.tokens(parent).forEach(t -> assertEquals(partition, ShardIds.partitionOf(t.id), t.id));
        List<String> children = storage.inTx(tx -> tx.childInstanceIds(parent));
        assertEquals(1, children.size());
        assertEquals(partition, ShardIds.partitionOf(children.getFirst()), "a sub-workflow shares its parent's partition");
    }

    @Test @DisplayName("C1: the two arms of a fork reported together are applied in one batch with one commit")
    void forkArmsShareOneCommit() {
        WorkflowEngine engine = engine(Partitioning.Variant.C1, 20_000);
        FlowSpec flow = forked(engine);
        String id = engine.start(flow.name(), flow.version(), Map.of(), null);
        List<TaskActivation> arms = poll(engine, flow, 10);
        assertEquals(2, arms.size(), "both arms ready at once");

        StatementLog log = new StatementLog();
        Map<String, RunResult> results;
        try (JdbcStorage.Observation ignored = storage.observe(log)) {
            results = engine.report(arms.stream().map(t -> run(t, WORKER)).toList());
        }
        results.forEach((task, r) -> assertTrue(r.ok(), task + ": " + r.error()));
        assertEquals(1, log.take().stream().filter(COMMIT::equals).count(), "both arms commit together");

        drain(engine, flow);
        assertEquals("COMPLETED", status(engine, id));
        ReportMailboxes.Stats stats = engine.mailboxStats();
        assertEquals(2, stats.largest(), stats.toString());
    }

    @Test @DisplayName("C0: every report commits on its own, in mailbox order")
    void c0CommitsEachReport() {
        WorkflowEngine engine = engine(Partitioning.Variant.C0, 20_000);
        FlowSpec flow = forked(engine);
        String id = engine.start(flow.name(), flow.version(), Map.of(), null);
        List<TaskActivation> arms = poll(engine, flow, 10);

        StatementLog log = new StatementLog();
        try (JdbcStorage.Observation ignored = storage.observe(log)) {
            engine.report(arms.stream().map(t -> run(t, WORKER)).toList())
                    .forEach((task, r) -> assertTrue(r.ok(), task + ": " + r.error()));
        }
        assertEquals(2, log.take().stream().filter(COMMIT::equals).count());
        drain(engine, flow);
        assertEquals("COMPLETED", status(engine, id));
    }

    @Test @DisplayName("a report the engine rejects fails alone; the rest of its batch is applied")
    void aRejectedReportFailsAlone() {
        WorkflowEngine engine = engine(Partitioning.Variant.C1, 20_000);
        FlowSpec flow = forked(engine);
        String id = engine.start(flow.name(), flow.version(), Map.of(), null);
        List<TaskActivation> arms = poll(engine, flow, 10);

        Map<String, RunResult> results = engine.report(List.of(run(arms.get(0), WORKER), run(arms.get(1), "someone-else")));
        assertTrue(results.get(arms.get(0).taskId()).ok());
        RunResult refused = results.get(arms.get(1).taskId());
        assertFalse(refused.ok());
        assertEquals(409, refused.errorStatus(), refused.error());

        engine.report(List.of(run(arms.get(1), WORKER))).values().forEach(r -> assertTrue(r.ok(), r.error()));
        drain(engine, flow);
        assertEquals("COMPLETED", status(engine, id));
    }

    @Test @DisplayName("reports from many threads at once all land, and the instances all complete")
    void concurrentReports() throws Exception {
        WorkflowEngine engine = engine(Partitioning.Variant.C1, 0);
        FlowSpec flow = forked(engine);
        List<String> ids = new ArrayList<>();
        for (int i = 0; i < 40; i++) ids.add(engine.start(flow.name(), flow.version(), Map.of(), null));

        for (List<TaskActivation> ready = poll(engine, flow, 200); !ready.isEmpty(); ready = poll(engine, flow, 200)) {
            List<Thread> threads = new ArrayList<>();
            List<RunResult> failures = Collections.synchronizedList(new ArrayList<>());
            for (TaskActivation t : ready) {
                threads.add(Thread.ofVirtual().start(() -> engine.report(List.of(run(t, WORKER))).values().stream()
                        .filter(r -> !r.ok()).forEach(failures::add)));
            }
            for (Thread t : threads) t.join();
            assertEquals(List.of(), failures);
        }
        for (String id : ids) assertEquals("COMPLETED", status(engine, id), id);
    }

    @Test @DisplayName("an instance minted before partitioning keeps the locked path")
    void aLegacyInstanceIsReportedUnderTheLock() {
        WorkflowEngine before = new WorkflowEngine(storage, new DefinitionRegistry(storage), 30_000);
        FlowSpec flow = forked(before);
        String id = before.start(flow.name(), flow.version(), Map.of(), null);
        assertTrue(ShardIds.partitionOf(id).isEmpty());

        WorkflowEngine engine = engine(Partitioning.Variant.C1, 0);
        drain(engine, flow);
        assertEquals("COMPLETED", status(engine, id));
        assertEquals(0, engine.mailboxStats().batches(), "nothing went through a mailbox");
    }

    @Test @DisplayName("c2 is refused: it needs the ownership fence, which the spike does not build")
    void c2IsRefused() {
        IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> Partitioning.parseVariant("c2"));
        assertTrue(e.getMessage().contains("fence"), e.getMessage());
        assertEquals(Partitioning.Variant.C0, Partitioning.parseVariant(" c0 "));
    }
}
