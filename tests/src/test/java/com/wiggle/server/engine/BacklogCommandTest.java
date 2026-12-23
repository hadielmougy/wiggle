package com.wiggle.server.engine;

import com.wiggle.client.flow.FlowSpec;
import com.wiggle.core.Ids;
import com.wiggle.core.InstanceView;
import com.wiggle.core.RetryPolicy;
import com.wiggle.core.ShardIds;
import com.wiggle.core.TaskActivation;
import com.wiggle.jdbc.JdbcStorage;
import com.wiggle.postgres.H2Dialect;
import com.wiggle.server.engine.WorkflowEngine.Run;
import com.wiggle.server.engine.WorkflowEngine.StepInput;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.BooleanSupplier;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Every write of a partitioned instance through its partition's owner under variant B1 (spec
 * chapter 87 §4, §7): fail, signal and cancel are backlog commands, answered with the engine's
 * rejection when it refuses one; due timers, retries, signal deadlines and expired leases of a
 * partitioned instance are acted on by its owner loop, and not by the leader's sweep.
 */
class BacklogCommandTest {

    private static final String WORKER = "backlog-c1";
    private static final int PARTITIONS = 16;

    interface Steps {
        Map<String, Object> work(Map<String, Object> ctx);
    }

    private JdbcStorage storage;
    private final Map<String, Run> wire = new ConcurrentHashMap<>();

    /** A fresh, migrated store of the dialect under test. */
    protected JdbcStorage storage() {
        return new JdbcStorage("jdbc:h2:mem:backlog-cmd-" + System.nanoTime() + ";MODE=PostgreSQL;DB_CLOSE_DELAY=-1",
                "sa", "", 8, new H2Dialect());
    }

    @BeforeEach void open() {
        System.setProperty("wiggle.command.pollMillis", "50");
        storage = storage();
        storage.migrate();
    }

    @AfterEach void close() {
        System.clearProperty("wiggle.command.pollMillis");
        storage.close();
    }

    private WorkflowEngine engine() {
        return new WorkflowEngine(storage, new DefinitionRegistry(storage), 30_000, InstanceIds.onShard(0),
                new Partitioning(PARTITIONS, 64, 0, 4096, Partitioning.Variant.B1),
                payload -> wire.get(new String(payload, StandardCharsets.UTF_8)));
    }

    private void report(WorkflowEngine engine, TaskActivation t) {
        String key = UUID.randomUUID().toString();
        wire.put(key, new Run(t.taskId(), WORKER, List.of(new StepInput(t.nodeId(), Map.of(), null)), false));
        engine.report(List.of(wire.get(key)), List.of(key.getBytes(StandardCharsets.UTF_8)), null)
                .forEach((id, r) -> assertTrue(r.ok(), id + ": " + r.errorStatus() + " " + r.error()));
    }

    private static FlowSpec register(WorkflowEngine engine, FlowSpec flow) {
        engine.register(flow.definition());
        return flow;
    }

    private static List<TaskActivation> poll(WorkflowEngine engine, FlowSpec flow, Long leaseMillis) {
        return engine.poll(WORKER, flow.definition().workerQueues(), 10, leaseMillis);
    }

    private static TaskActivation awaitTask(WorkflowEngine engine, FlowSpec flow, Long leaseMillis) throws Exception {
        long deadline = System.currentTimeMillis() + 10_000;
        while (System.currentTimeMillis() < deadline) {
            List<TaskActivation> ready = poll(engine, flow, leaseMillis);
            if (!ready.isEmpty()) return ready.getFirst();
            Thread.sleep(20);
        }
        throw new AssertionError("no task of " + flow.name() + " became ready");
    }

    private static void await(BooleanSupplier condition, String what) throws Exception {
        long deadline = System.currentTimeMillis() + 10_000;
        while (!condition.getAsBoolean() && System.currentTimeMillis() < deadline) Thread.sleep(20);
        assertTrue(condition.getAsBoolean(), what);
    }

    private static String status(WorkflowEngine engine, String id) {
        return engine.instance(id).map(InstanceView::status).orElseThrow();
    }

    private static long commands(WorkflowEngine engine) {
        return engine.backlogStats().commands();
    }

    @Test @DisplayName("a signal is a backlog command; a signal nobody waits for is answered with the conflict")
    void signalThroughTheOwner() throws Exception {
        WorkflowEngine engine = engine();
        FlowSpec flow = register(engine, FlowSpec.define("bc-signal-" + Ids.next("wf"), 1, Map.class, Steps.class,
                (f, s) -> f.thenAwait("approval").thenApply(s::work)));
        String id = engine.start(flow.name(), flow.version(), Map.of(), null);
        assertTrue(ShardIds.partitionOf(id).isPresent());

        EngineException early = assertThrows(EngineException.class, () -> engine.signal(id, "other", null));
        assertEquals(409, early.statusCode(), early.getMessage());

        engine.signal(id, "approval", Map.of("approved", true));
        assertEquals(2, commands(engine), "both signals were applied by the owner");
        report(engine, awaitTask(engine, flow, null));
        assertEquals("COMPLETED", status(engine, id));
    }

    @Test @DisplayName("a failure is a backlog command; one under another lease is answered with the conflict")
    void failThroughTheOwner() throws Exception {
        WorkflowEngine engine = engine();
        FlowSpec flow = register(engine, FlowSpec.define("bc-fail-" + Ids.next("wf"), 1, Map.class, Steps.class,
                (f, s) -> f.thenApply(s::work, RetryPolicy.none())));
        String id = engine.start(flow.name(), flow.version(), Map.of(), null);
        TaskActivation t = awaitTask(engine, flow, null);

        EngineException stolen = assertThrows(EngineException.class,
                () -> engine.fail(t.taskId(), "someone-else", "boom", false));
        assertEquals(409, stolen.statusCode(), stolen.getMessage());

        engine.fail(t.taskId(), WORKER, "boom", false);
        assertEquals("FAILED", status(engine, id));
        assertEquals(2, commands(engine));
    }

    @Test @DisplayName("cancelling a parent through its owner cascades to its partitioned child")
    void cancelCascadesThroughTheOwners() throws Exception {
        WorkflowEngine engine = engine();
        String child = "bc-child-" + Ids.next("wf");
        register(engine, FlowSpec.define(child, 1, Map.class, Steps.class,
                (f, s) -> f.thenAwait("never-arrives").thenApply(s::work)));
        FlowSpec parent = register(engine, FlowSpec.define("bc-parent-" + Ids.next("wf"), 1, Map.class, Steps.class,
                (f, s) -> f.thenSubFlow("delegate", child, Map.class).thenApply(s::work)));
        String id = engine.start(parent.name(), parent.version(), Map.of(), null);
        String childId = engine.pendingSignals(10).getFirst().instanceId;
        assertTrue(ShardIds.partitionOf(childId).isPresent());

        engine.cancel(id, "changed my mind");
        assertEquals("CANCELLED", status(engine, id));
        assertEquals("CANCELLED", status(engine, childId));
        assertEquals(2, commands(engine), "the parent's cancel and the child's");
    }

    @Test @DisplayName("a due timer of a partitioned instance is fired by its owner, not by the leader")
    void timerFiredByTheOwner() throws Exception {
        WorkflowEngine engine = engine();
        FlowSpec flow = register(engine, FlowSpec.define("bc-timer-" + Ids.next("wf"), 1, Map.class, Steps.class,
                (f, s) -> f.thenSleep("nap", Duration.ofMillis(100)).thenApply(s::work)));
        String id = engine.start(flow.name(), flow.version(), Map.of(), null);
        Thread.sleep(150);
        assertEquals(0, engine.fireDueTimers(100), "the leader leaves a partitioned timer to its owner");

        report(engine, awaitTask(engine, flow, null));
        assertEquals("COMPLETED", status(engine, id));
        assertTrue(engine.backlogStats().swept() >= 1, engine.backlogStats().toString());
    }

    @Test @DisplayName("a missed signal deadline of a partitioned instance fails it through its owner")
    void signalDeadlineByTheOwner() throws Exception {
        WorkflowEngine engine = engine();
        FlowSpec flow = register(engine, FlowSpec.define("bc-deadline-" + Ids.next("wf"), 1, Map.class, Steps.class,
                (f, s) -> f.thenAwait("approval", Duration.ofMillis(100)).thenApply(s::work)));
        String id = engine.start(flow.name(), flow.version(), Map.of(), null);
        Thread.sleep(150);
        assertEquals(0, engine.fireDueSignalDeadlines(100), "the leader leaves a partitioned deadline to its owner");
        await(() -> "FAILED".equals(status(engine, id)), "the owner failed the instance at its deadline");
    }

    @Test @DisplayName("an expired lease is reclaimed and its retry promoted by the owner, not by the leader")
    void leaseReclaimedAndRetriedByTheOwner() throws Exception {
        WorkflowEngine engine = engine();
        FlowSpec flow = register(engine, FlowSpec.define("bc-lease-" + Ids.next("wf"), 1, Map.class, Steps.class,
                (f, s) -> f.thenApply(s::work, RetryPolicy.fixed(3, Duration.ofMillis(100)))));
        String id = engine.start(flow.name(), flow.version(), Map.of(), null);
        TaskActivation first = awaitTask(engine, flow, 100L);
        Thread.sleep(150);
        assertEquals(0, engine.reclaimExpiredLeases(100), "the leader leaves a partitioned lease to its owner");
        assertEquals(0, engine.promoteDueRetries(100), "and its retry");

        TaskActivation again = awaitTask(engine, flow, null);
        assertEquals(first.taskId(), again.taskId(), "the same task, on its next attempt");
        report(engine, again);
        assertEquals("COMPLETED", status(engine, id));
    }

    @Test @DisplayName("an instance minted before partitioning keeps the locked path and the leader's sweep")
    void legacyInstanceKeepsTheLeader() throws Exception {
        WorkflowEngine before = new WorkflowEngine(storage, new DefinitionRegistry(storage), 30_000);
        FlowSpec flow = register(before, FlowSpec.define("bc-legacy-" + Ids.next("wf"), 1, Map.class, Steps.class,
                (f, s) -> f.thenAwait("approval").thenApply(s::work)));
        String id = before.start(flow.name(), flow.version(), Map.of(), null);
        String sleeper = before.start(register(before, FlowSpec.define("bc-legacy-nap-" + Ids.next("wf"), 1, Map.class,
                Steps.class, (f, s) -> f.thenSleep("nap", Duration.ofMillis(50)).thenApply(s::work))).name(), 1, Map.of(), null);
        assertTrue(ShardIds.partitionOf(id).isEmpty());

        WorkflowEngine engine = engine();
        engine.signal(id, "approval", null);
        Thread.sleep(100);
        assertEquals(1, engine.fireDueTimers(100), "the leader fires an unpartitioned timer");
        assertEquals(0, commands(engine), "nothing went through the backlog");
        assertEquals("RUNNING", status(engine, sleeper));
    }
}
