package com.wiggle.client;

import com.wiggle.client.flow.FlowSpec;
import com.wiggle.client.worker.PollResult;
import com.wiggle.client.worker.Worker;
import com.wiggle.client.worker.WorkerOptions;
import com.wiggle.core.NodeKind;
import com.wiggle.core.Tls;
import com.wiggle.proto.*;
import io.grpc.ChannelCredentials;
import io.grpc.Grpc;
import io.grpc.InsecureChannelCredentials;
import io.grpc.ManagedChannel;
import io.grpc.Metadata;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.TlsChannelCredentials;
import io.grpc.stub.MetadataUtils;
import io.github.shield.internal.RetriesExhaustedException;

import java.util.*;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

public final class WiggleClient implements AutoCloseable {

    private final ManagedChannel channel;
    private final WiggleControlPlaneGrpc.WiggleControlPlaneBlockingStub stub;

    private static final AtomicInteger WORKERS = new AtomicInteger();
    private final String workerId = "worker-" + ProcessHandle.current().pid() + "-" + WORKERS.incrementAndGet();
    private final Object workerLock = new Object();
    private final List<Bound> bound = new ArrayList<>();
    private WorkerOptions workerOptions = WorkerOptions.defaults();
    private Worker worker;

    /**
     * Connects with TLS if {@code WIGGLE_TLS_*} is configured, otherwise plaintext, presenting the
     * API key in {@code WIGGLE_API_KEY} when one is set.
     */
    public WiggleClient(String target) {
        this(target, Tls.Options.fromEnvironment());
    }

    /**
     * Connects to {@code target}, using TLS when {@code tls} carries a keystore and/or truststore:
     * the truststore verifies the server, and the keystore presents a client certificate for mTLS.
     * With neither, the channel is plaintext. Presents the API key in {@code WIGGLE_API_KEY} when set.
     */
    public WiggleClient(String target, Tls.Options tls) {
        this(target, tls, tls.any());
    }

    /**
     * Connects to {@code target}, forcing TLS when {@code requireTls} is set even if {@code tls}
     * carries no stores -- so a server whose certificate chains to a CA already in the JVM default
     * trust store can be reached without configuring a truststore. A configured truststore/keystore
     * still overrides the default trust and adds a client certificate for mTLS.
     */
    public WiggleClient(String target, Tls.Options tls, boolean requireTls) {
        this(target, tls, requireTls, apiKeyFromEnvironment());
    }

    /**
     * As {@link #WiggleClient(String, Tls.Options, boolean)}, presenting {@code apiKey} on every
     * call as {@code authorization: Bearer <key>}; null presents none. A key travels in the clear on a
     * plaintext channel, so use one with TLS.
     */
    public WiggleClient(String target, Tls.Options tls, boolean requireTls, String apiKey) {
        this.channel = Grpc.newChannelBuilder(stripScheme(target), channelCredentials(tls, requireTls)).build();
        WiggleControlPlaneGrpc.WiggleControlPlaneBlockingStub s = WiggleControlPlaneGrpc.newBlockingStub(channel);
        if (apiKey != null && !apiKey.isBlank()) {
            Metadata headers = new Metadata();
            headers.put(Metadata.Key.of("authorization", Metadata.ASCII_STRING_MARSHALLER), "Bearer " + apiKey.trim());
            s = s.withInterceptors(MetadataUtils.newAttachHeadersInterceptor(headers));
        }
        this.stub = s;
    }

    /** {@code -Dwiggle.api.key}, else {@code WIGGLE_API_KEY}; null when neither is set. */
    static String apiKeyFromEnvironment() {
        String v = System.getProperty("wiggle.api.key");
        if (v == null) v = System.getenv("WIGGLE_API_KEY");
        return v == null || v.isBlank() ? null : v;
    }

    private static ChannelCredentials channelCredentials(Tls.Options tls, boolean requireTls) {
        if (!requireTls && !tls.any()) return InsecureChannelCredentials.create();
        TlsChannelCredentials.Builder b = TlsChannelCredentials.newBuilder();
        if (tls.hasTrustStore()) b.trustManager(Tls.trustManagers(tls));   // else the JVM default trust store
        if (tls.hasKeyStore()) b.keyManager(Tls.keyManagers(tls));         // client cert for mTLS
        return b.build();
    }

    private static String stripScheme(String target) {
        int i = target.indexOf("://");
        return i < 0 ? target : target.substring(i + 3);
    }

    public void register(FlowSpec flowSpec) {
        register(flowSpec, false);
    }

    /**
     * Publishes {@code flowSpec} and binds {@code handlers} to it on this client's worker, which the
     * first such call creates with {@link WorkerOptions#defaults()}. The worker serves every version
     * of the flow and polls from {@link #start()} until {@link #close()}. Handlers are bound before
     * the worker starts; registering one after it fails.
     */
    public void register(FlowSpec flowSpec, Object handlers) {
        register(flowSpec, handlers, null);
    }

    /**
     * {@link #register(FlowSpec, Object)}, running the worker with {@code options}; null keeps the
     * options it has. Options given later, here or to {@link #start(WorkerOptions)}, replace them.
     */
    public void register(FlowSpec flowSpec, Object handlers, WorkerOptions options) {
        Objects.requireNonNull(handlers, "handlers");
        synchronized (workerLock) {
            if (worker != null && worker.isRunning()) {
                throw new IllegalStateException("the worker is running; register handlers before start()");
            }
            register(flowSpec);
            Bound b = new Bound(flowSpec.name(), handlers);
            bound.add(b);
            try {
                if (worker == null || (options != null && !options.equals(workerOptions))) {
                    newWorker(options == null ? workerOptions : options);
                } else {
                    worker.registerHandler(b.flow(), b.handlers());
                }
            } catch (RuntimeException e) {
                bound.remove(b);
                throw e;
            }
        }
    }

    /** Starts the worker that {@link #register(FlowSpec, Object)} created; a running worker is left as it is. */
    public void start() {
        start(null);
    }

    /** {@link #start()}, running the worker with {@code options}; null keeps the options it has. */
    public void start(WorkerOptions options) {
        synchronized (workerLock) {
            if (worker == null) {
                throw new IllegalStateException("no handlers to run; register(flowSpec, handlers) first");
            }
            if (worker.isRunning()) return;
            if (options != null && !options.equals(workerOptions)) newWorker(options);
            worker.start();
        }
    }

    private void newWorker(WorkerOptions options) {
        Worker w = new Worker(this, workerId, options);
        for (Bound b : bound) w.registerHandler(b.flow(), b.handlers());
        worker = w;
        workerOptions = options;
    }

    private record Bound(String flow, Object handlers) {}

    /**
     * Publishes a topology at the version it declares. Re-registering the same graph is a no-op;
     * re-registering a <em>changed</em> graph under a version that already exists fails, because
     * instances running on that version would otherwise have it swapped underneath them.
     *
     * <p>{@code force} asks the server to replace it anyway -- for a local edit-run loop where
     * bumping the version every time is noise. The server refuses unless it is started with
     * {@code WIGGLE_ALLOW_GRAPH_REPLACE=true}, so a {@code force} left in application code cannot
     * rewrite a graph in production.
     */
    public void register(FlowSpec flowSpec, boolean force) {
        call(() -> stub.registerWorkflow(WorkflowDefinition.newBuilder()
                .setDefinition(ProtoJson.toStruct(flowSpec.definition().toJson()))
                .setForce(force)
                .build()));
    }

    /**
     * The dispatchable backlog split by (workflow, version, queue), each flagged with whether a worker
     * polling that node would claim it. An uncovered slice is work nothing can pick up -- a queue
     * nobody polls, or a version every worker has scoped itself out of.
     */
    public List<BacklogSlice> backlogCoverage(int max) {
        return Wire.backlogSlices(call(() -> stub.getBacklogCoverage(
                com.wiggle.proto.BacklogCoverageRequest.newBuilder().setMax(max).build())));
    }

    /**
     * Full-text search over instances: every word of {@code text} must occur in an instance's
     * correlation id, context, termination reason or error. {@code workflow}, {@code status} and the
     * {@code updatedFrom}/{@code updatedTo} bounds (epoch millis) filter, null for none. With
     * {@code partialOk}, a search shard that does not answer leaves the result partial instead of
     * failing it.
     */
    public SearchResult search(String text, String workflow, String status, Long updatedFrom, Long updatedTo,
                               int limit, boolean partialOk) {
        return search(text, workflow, status, updatedFrom, updatedTo, limit, partialOk, List.of());
    }

    /**
     * {@link #search(String, String, String, Long, Long, int, boolean)}, keeping the instances whose
     * search attributes satisfy every filter. A flow declares them with
     * {@code GraphBuilder.searchAttribute}, so the filters need a {@code workflow}; the server answers
     * 400 without one. An instance that does not hold an attribute, or holds it as another type, does
     * not match. Empty {@code text} matches on the filters alone.
     */
    public SearchResult search(String text, String workflow, String status, Long updatedFrom, Long updatedTo,
                               int limit, boolean partialOk, List<AttributeFilter> attributes) {
        com.wiggle.proto.SearchRequest.Builder req = com.wiggle.proto.SearchRequest.newBuilder()
                .setText(text == null ? "" : text).setLimit(limit).setPartialOk(partialOk);
        for (AttributeFilter f : attributes) req.addAttributes(f.toProto());
        if (workflow != null) req.setWorkflow(workflow);
        if (status != null) req.setStatus(status);
        if (updatedFrom != null) req.setUpdatedFrom(updatedFrom);
        if (updatedTo != null) req.setUpdatedTo(updatedTo);
        com.wiggle.proto.SearchResult r = call(() -> stub.searchInstances(req.build()));
        List<SearchHit> hits = new ArrayList<>();
        for (com.wiggle.proto.SearchHit h : r.getHitsList()) {
            hits.add(new SearchHit(h.getInstanceId(), h.getWorkflow(), h.getVersion(), h.getStatus(),
                    h.getCorrelationId().isEmpty() ? null : h.getCorrelationId(), h.getCreatedAt(), h.getUpdatedAt(),
                    h.getScore(), h.getPurged()));
        }
        return new SearchResult(hits, r.getPartial());
    }

    /**
     * A condition on a search attribute: {@code value} is a String, Long (or Integer), BigDecimal (or
     * Double) or Boolean. Text and boolean attributes are compared for equality only.
     */
    public record AttributeFilter(String name, com.wiggle.core.criteria.Op op, Object value) {
        public static AttributeFilter eq(String name, Object value) { return new AttributeFilter(name, com.wiggle.core.criteria.Op.EQUAL, value); }
        public static AttributeFilter lt(String name, Number value) { return new AttributeFilter(name, com.wiggle.core.criteria.Op.LESS_THAN, value); }
        public static AttributeFilter le(String name, Number value) { return new AttributeFilter(name, com.wiggle.core.criteria.Op.LESS_THAN_OR_EQUAL, value); }
        public static AttributeFilter gt(String name, Number value) { return new AttributeFilter(name, com.wiggle.core.criteria.Op.GREATER_THAN, value); }
        public static AttributeFilter ge(String name, Number value) { return new AttributeFilter(name, com.wiggle.core.criteria.Op.GREATER_THAN_OR_EQUAL, value); }

        com.wiggle.proto.SearchAttributeFilter toProto() {
            com.wiggle.proto.CriteriaLiteral.Builder v = com.wiggle.proto.CriteriaLiteral.newBuilder();
            switch (value) {
                case String s -> v.setText(s);
                case Boolean b -> v.setFlag(b);
                case Long l -> v.setInteger(l);
                case Integer i -> v.setInteger(i);
                case Number n -> v.setDecimal(new java.math.BigDecimal(n.toString()).toPlainString());
                case null, default -> throw new IllegalArgumentException("attribute '" + name
                        + "' compares with a String, Number or Boolean, got " + value);
            }
            return com.wiggle.proto.SearchAttributeFilter.newBuilder().setName(name).setOp(op.name()).setValue(v).build();
        }
    }

    /** One search hit; {@code purged} when the instance is gone and only its document remains. */
    public record SearchHit(String instanceId, String workflow, int version, String status, String correlationId,
                            long createdAt, long updatedAt, double score, boolean purged) {}

    /** Search hits, best first; {@code partial} when a search shard did not answer. */
    public record SearchResult(List<SearchHit> hits, boolean partial) {}

    /** One slice of the dispatchable backlog. See {@link #backlogCoverage(int)}. */
    /** {@code coverage} is COVERED, CONDITIONAL or UNCOVERED (empty from a server that predates it);
     *  {@code claimable} how many ready tasks a live worker would claim, null when not counted;
     *  {@code criteria} the worker criteria a conditional slice depends on. */
    public record BacklogSlice(String workflow, int version, String queue, int readyCount,
                               long oldestAvailableAt, boolean covered, int livePollers,
                               String coverage, Integer claimable, List<String> criteria) {

        public BacklogSlice(String workflow, int version, String queue, int readyCount,
                            long oldestAvailableAt, boolean covered, int livePollers) {
            this(workflow, version, queue, readyCount, oldestAvailableAt, covered, livePollers, "", null, List.of());
        }
    }

    /**
     * Per-node duration statistics for one workflow version over its newest {@code sample} timed
     * steps that finished after {@code since} (epoch millis; 0 = no bound). A null or zero version
     * means the latest. Slowest 95th percentile first, so the head of the list is the bottleneck.
     */
    public java.util.List<com.wiggle.core.NodeStats> stepStats(String workflow, Integer version, long since, int sample) {
        com.wiggle.proto.StepStatsRequest.Builder req = com.wiggle.proto.StepStatsRequest.newBuilder()
                .setWorkflow(workflow).setSince(since).setSample(sample);
        if (version != null) req.setVersion(version);
        return Wire.nodeStats(call(() -> stub.getStepStats(req.build())));
    }

    /**
     * The next entries of the event log for {@code consumer}, oldest first, long-polling up to
     * {@code waitMillis} for one to appear. A consumer is a named cursor: its first poll registers
     * it at the log's tail ({@code startFrom} 0), at the earliest entry still retained ({@code -1}),
     * or, on a log that is not sharded, after the seq it names; later polls ignore {@code startFrom}.
     *
     * <p>Delivery is at-least-once and the cursor only moves on an ack, so a consumer that dies
     * mid-batch is served the same entries again. Acknowledge what you have handled with
     * {@link #ackEvents(String, String)} and the last entry's {@link com.wiggle.core.EventView#cursor()}.
     */
    public java.util.List<com.wiggle.core.EventView> pollEvents(String consumer, int max, long waitMillis, long startFrom) {
        return Wire.events(call(() -> stub.pollEvents(com.wiggle.proto.PollEventsRequest.newBuilder()
                .setConsumer(consumer).setMax(max).setWaitMillis(waitMillis).setStartFrom(startFrom).build())));
    }

    /**
     * Acknowledges, for {@code consumer}, the event whose {@link com.wiggle.core.EventView#cursor()} this
     * is and every event served before it; cumulative, never backwards.
     */
    public void ackEvents(String consumer, String cursor) {
        call(() -> stub.ackEvents(com.wiggle.proto.AckEventsRequest.newBuilder()
                .setConsumer(consumer).setAckedCursor(cursor).build()));
    }

    /** Acknowledges every event up to {@code ackedSeq} for {@code consumer}; cumulative, never backwards.
     *  Only for a log that is not sharded: a sharded one refuses it, and takes {@link #ackEvents(String, String)}. */
    public void ackEvents(String consumer, long ackedSeq) {
        call(() -> stub.ackEvents(com.wiggle.proto.AckEventsRequest.newBuilder()
                .setConsumer(consumer).setAckedSeq(ackedSeq).build()));
    }

    /**
     * The registered graph for {@code name} -- the server's source of truth for a workflow's step
     * names, kinds, and queues. Throws {@link WiggleApiException} with status 404 if the workflow was
     * never registered. Used by {@link Worker#handle} reconciliation.
     */
    public com.wiggle.core.WorkflowDefinition getWorkflow(String name) {
        return getWorkflow(name, null);
    }

    /** {@code version} null = the latest registered; otherwise that exact version. */
    public com.wiggle.core.WorkflowDefinition getWorkflow(String name, Integer version) {
        GetWorkflowRequest.Builder req = GetWorkflowRequest.newBuilder().setName(name);
        if (version != null) req.setVersion(version);
        WorkflowDefinition def = call(() -> stub.getWorkflow(req.build()));
        return com.wiggle.core.WorkflowDefinition.fromJson(ProtoJson.fromStruct(def.getDefinition()));
    }

    public String start(String workflow, Object context) {
        return start(workflow, context, null, null);
    }

    public String start(FlowSpec flowSpec, Object context) {
        return start(flowSpec.name(), context, flowSpec.version(), null);
    }

    public String start(String workflow, Object context, Integer version, String correlationId) {
        StartInstanceRequest.Builder req = StartInstanceRequest.newBuilder().setWorkflow(workflow);
        if (context != null) req.setContext(ProtoJson.toValue(com.wiggle.core.RecordMapper.toJson(context)));
        if (version != null) req.setVersion(version);
        if (correlationId != null) req.setCorrelationId(correlationId);
        return call(() -> stub.startInstance(req.build())).getInstanceId();
    }

    public com.wiggle.core.InstanceView instance(String instanceId) {
        InstanceDetail detail = call(() -> stub.getInstance(
                InstanceIdRequest.newBuilder().setInstanceId(instanceId).build()));
        return Wire.instanceView(detail.getInstance());
    }

    /** An instance plus its tokens (the {@code GetInstance} detail; {@link #instance} drops the tokens). */
    public InstanceWithTokens instanceDetail(String instanceId) {
        InstanceDetail detail = call(() -> stub.getInstance(
                InstanceIdRequest.newBuilder().setInstanceId(instanceId).build()));
        java.util.List<TokenInfo> tokens = new java.util.ArrayList<>();
        for (Token t : detail.getTokensList()) tokens.add(Wire.tokenInfo(t));
        return new InstanceWithTokens(Wire.instanceView(detail.getInstance()), tokens);
    }

    /** The names of all registered workflows. */
    public java.util.List<String> workflowNames() {
        return call(() -> stub.listWorkflows(Empty.getDefaultInstance())).getWorkflowsList();
    }

    /** Lists instances filtered by {@code workflow} and/or {@code status} (either may be null), newest first. */
    public java.util.List<com.wiggle.core.InstanceView> listInstances(String workflow, String status, int limit) {
        ListInstancesRequest.Builder req = ListInstancesRequest.newBuilder().setLimit(limit);
        if (workflow != null) req.setWorkflow(workflow);
        if (status != null) req.setStatus(status);
        InstanceList list = call(() -> stub.listInstances(req.build()));
        java.util.List<com.wiggle.core.InstanceView> out = new java.util.ArrayList<>();
        for (InstanceView v : list.getInstancesList()) out.add(Wire.instanceView(v));
        return out;
    }

    /** An instance view plus the (proto-shaped) tokens driving it. */
    public record InstanceWithTokens(com.wiggle.core.InstanceView instance, java.util.List<TokenInfo> tokens) {}

    /**
     * A token as carried on the wire (thinner than the server row: no queue/leaseExpires/updatedAt).
     * {@code startedAt}/{@code finishedAt} are null for an untimed step; {@code input}/{@code output}
     * are the step's recorded JSON, null where none was recorded.
     */
    public record TokenInfo(String id, String nodeId, String kind, String status, String activity,
                            int attempt, long availableAt, String leaseOwner, String lastError,
                            Long startedAt, Long finishedAt, long createdAt, Object input, Object output) {}

    /** Instances started with {@code correlationId} (a business key), newest first (default limit 50). */
    public java.util.List<com.wiggle.core.InstanceView> findByCorrelation(String correlationId) {
        return findByCorrelation(correlationId, 50);
    }

    public java.util.List<com.wiggle.core.InstanceView> findByCorrelation(String correlationId, int limit) {
        InstanceList list = call(() -> stub.listInstances(ListInstancesRequest.newBuilder()
                .setCorrelationId(correlationId).setLimit(limit).build()));
        java.util.List<com.wiggle.core.InstanceView> out = new java.util.ArrayList<>();
        for (InstanceView v : list.getInstancesList()) out.add(Wire.instanceView(v));
        return out;
    }

    public com.wiggle.core.InstanceView awaitCompletion(String instanceId, java.time.Duration timeout) {
        long deadline = System.nanoTime() + timeout.toNanos();
        com.wiggle.core.InstanceView v = instance(instanceId);
        while (!v.isTerminal()) {
            if (System.nanoTime() > deadline) {
                throw new IllegalStateException("instance " + instanceId + " still " + v.status()
                        + " after " + timeout);
            }
            sleep(50);
            v = instance(instanceId);
        }
        return v;
    }

    public void cancel(String instanceId, String reason) {
        call(() -> stub.cancelInstance(CancelInstanceRequest.newBuilder()
                .setInstanceId(instanceId)
                .setReason(reason == null ? "" : reason)
                .build()));
    }

    public Map<String, Object> cluster() {
        return Wire.clusterMap(call(() -> stub.getCluster(Empty.getDefaultInstance())));
    }

    public PollResult poll(String workerId, Collection<String> queues, int max,
                           long leaseMillis, long waitMillis) {
        return poll(workerId, queues, java.util.Set.of(), max, leaseMillis, waitMillis);
    }

    /**
     * {@code versions} empty = claim every version, which is what an unversioned worker sends.
     * Non-empty scopes the claim to those (workflow, version) pairs.
     */
    public PollResult poll(String workerId, Collection<String> queues,
                           Collection<com.wiggle.core.WorkflowVersion> versions, int max,
                           long leaseMillis, long waitMillis) {
        PollRequest.Builder b = PollRequest.newBuilder()
                .setWorkerId(workerId)
                .addAllQueues(queues)
                .setMax(max)
                .setLeaseMillis(leaseMillis)
                .setWaitMillis(waitMillis);
        for (com.wiggle.core.WorkflowVersion v : versions) {
            b.addVersions(com.wiggle.proto.WorkflowVersion.newBuilder()
                    .setWorkflow(v.workflow()).setVersion(v.version()).build());
        }
        return poll(b);
    }

    /**
     * Polls with criteria instead of queue names: claims only tasks on the criteria's queues that the
     * entry for their queue matches. {@code versions} scopes the claim as in the queue-name form.
     */
    public PollResult poll(String workerId, List<com.wiggle.core.criteria.QueueCriteria> criteria,
                           Collection<com.wiggle.core.WorkflowVersion> versions, int max,
                           long leaseMillis, long waitMillis) {
        PollRequest.Builder b = PollRequest.newBuilder()
                .setWorkerId(workerId)
                .setMax(max)
                .setLeaseMillis(leaseMillis)
                .setWaitMillis(waitMillis);
        for (com.wiggle.core.criteria.QueueCriteria c : com.wiggle.core.criteria.QueueCriteria.forPoll(criteria)) {
            b.addCriteria(Wire.criteria(c));
        }
        for (com.wiggle.core.WorkflowVersion v : versions) {
            b.addVersions(com.wiggle.proto.WorkflowVersion.newBuilder()
                    .setWorkflow(v.workflow()).setVersion(v.version()).build());
        }
        return poll(b);
    }

    private PollResult poll(PollRequest.Builder b) {
        PollRequest req = b.build();
        TaskList res = call(() -> stub.pollTasks(req));
        List<com.wiggle.core.TaskActivation> out = new ArrayList<>(res.getTasksCount());
        for (com.wiggle.proto.TaskActivation t : res.getTasksList()) out.add(Wire.taskActivation(t));
        return new PollResult(out, res.getRetryAfterMillis());
    }

    public void fail(String taskId, String leaseOwner, String message, boolean retryable) {
        call(() -> stub.failTask(TaskFailureRequest.newBuilder()
                .setTaskId(taskId)
                .setLeaseOwner(leaseOwner)
                .setMessage(message)
                .setRetryable(retryable)
                .build()));
    }

    /** Delivers a named signal to a running instance; {@code payload} merges into its context. */
    public void signal(String instanceId, String signal, Object payload) {
        SignalRequest.Builder req = SignalRequest.newBuilder().setInstanceId(instanceId).setSignal(signal);
        if (payload != null) req.setPayload(ProtoJson.toValue(com.wiggle.core.RecordMapper.toJson(payload)));
        call(() -> stub.signalInstance(req.build()));
    }

    /** Creates a recurring start on a fixed interval; returns the schedule id. */
    public String createSchedule(String workflow, java.time.Duration every, Object context) {
        CreateScheduleRequest.Builder req = CreateScheduleRequest.newBuilder()
                .setWorkflow(workflow).setEveryMillis(every.toMillis());
        if (context != null) req.setContext(ProtoJson.toValue(com.wiggle.core.RecordMapper.toJson(context)));
        return call(() -> stub.createSchedule(req.build())).getId();
    }

    /** Creates a recurring start on a five-field cron expression (evaluated in UTC); returns the schedule id. */
    public String createCronSchedule(String workflow, String cron, Object context) {
        CreateScheduleRequest.Builder req = CreateScheduleRequest.newBuilder()
                .setWorkflow(workflow).setCron(cron);
        if (context != null) req.setContext(ProtoJson.toValue(com.wiggle.core.RecordMapper.toJson(context)));
        return call(() -> stub.createSchedule(req.build())).getId();
    }

    /** All schedules on the server. {@code everyMillis} is 0 for cron schedules; {@code cron} is null for interval ones. */
    public List<ScheduleInfo> schedules() {
        return call(() -> stub.listSchedules(Empty.getDefaultInstance())).getSchedulesList().stream()
                .map(Wire::scheduleInfo)
                .toList();
    }

    public void deleteSchedule(String id) {
        call(() -> stub.deleteSchedule(ScheduleIdRequest.newBuilder().setId(id).build()));
    }

    public record ScheduleInfo(String id, String workflow, long everyMillis, String cron,
                               long nextFireAt, long createdAt) {}

    public void heartbeat(String taskId, String leaseOwner, long extendMillis) {
        call(() -> stub.heartbeatTask(HeartbeatRequest.newBuilder()
                .setTaskId(taskId)
                .setLeaseOwner(leaseOwner)
                .setExtendMillis(extendMillis)
                .build()));
    }

    /**
     * Reports finished work: one step, or the ordered run of steps this worker chained locally.
     * The server decides from the workflow's mode whether the continuation comes back leased to
     * this worker ({@code nextTaskId}) or is released. {@code finalHandback} says this worker will
     * not take another step whatever the mode allows.
     *
     * <p>One run, so its refusal is this call's failure: it raises {@link WiggleApiException} with
     * the status the run was refused under, the same as any other single-instance operation.
     */
    public com.wiggle.core.ReportResult reportSteps(String taskId, String leaseOwner,
                                                    List<StepReport> steps, boolean finalHandback) {
        return reportSteps(taskId, leaseOwner, steps, finalHandback, List.of());
    }

    /**
     * The same, from a worker that polled with {@code criteria}: the server leases the continuation
     * back only when the entry for its queue matches it.
     */
    public com.wiggle.core.ReportResult reportSteps(String taskId, String leaseOwner, List<StepReport> steps,
                                                    boolean finalHandback,
                                                    List<com.wiggle.core.criteria.QueueCriteria> criteria) {
        RunSubmission run = new RunSubmission(taskId, leaseOwner, steps, finalHandback, criteria);
        RunOutcome only = reportSteps(List.of(run)).get(taskId);
        if (only == null) throw new WiggleApiException(500, "no answer for run " + taskId, null);
        if (!only.ok()) throw new WiggleApiException(only.errorStatus(), only.error(), null);
        return only.outcome();
    }

    /**
     * One reported step: exactly one of {@code merge} (task) or {@code predicateValue} (predicate),
     * plus what it emitted and the branches it created.
     */
    public record StepReport(String nodeId, Object merge, Boolean predicateValue, Long startedAt, Long finishedAt,
                             java.util.List<com.wiggle.core.EmittedEvent> events,
                             java.util.List<com.wiggle.core.CreatedBranch> branches) {

        public StepReport {
            events = events == null ? java.util.List.of() : java.util.List.copyOf(events);
            branches = branches == null ? java.util.List.of() : java.util.List.copyOf(branches);
        }

        public StepReport(String nodeId, Object merge, Boolean predicateValue, Long startedAt, Long finishedAt,
                          java.util.List<com.wiggle.core.EmittedEvent> events) {
            this(nodeId, merge, predicateValue, startedAt, finishedAt, events, java.util.List.of());
        }

        public StepReport(String nodeId, Object merge, Boolean predicateValue) {
            this(nodeId, merge, predicateValue, null, null, java.util.List.of());
        }

        public StepReport(String nodeId, Object merge, Boolean predicateValue, Long startedAt, Long finishedAt) {
            this(nodeId, merge, predicateValue, startedAt, finishedAt, java.util.List.of());
        }
    }

    /** One instance's worth of a report: exactly the arguments of the single-run {@link #reportSteps}. */
    public record RunSubmission(String taskId, String leaseOwner, List<StepReport> steps, boolean finalHandback,
                                List<com.wiggle.core.criteria.QueueCriteria> criteria) {

        public RunSubmission {
            criteria = criteria == null ? List.of() : List.copyOf(criteria);
        }

        public RunSubmission(String taskId, String leaseOwner, List<StepReport> steps, boolean finalHandback) {
            this(taskId, leaseOwner, steps, finalHandback, List.of());
        }
    }

    /** A run's fate: what it applied to, or the status and message it was refused under. A refused
     *  run wrote nothing and may be reported again in a call of its own. */
    public record RunOutcome(com.wiggle.core.ReportResult outcome, int errorStatus, String error) {
        public boolean ok() { return outcome != null; }
    }

    /**
     * The same report for several independent runs, applied in one server-side commit where
     * batching is sound. Answers are keyed by task id, one per submitted run, and a refused run
     * carries the status it was refused under rather than failing the call.
     */
    public Map<String, RunOutcome> reportSteps(List<RunSubmission> runs) {
        ReportStepsRequest.Builder req = ReportStepsRequest.newBuilder();
        for (RunSubmission run : runs) {
            ReportedRun.Builder one = ReportedRun.newBuilder()
                    .setTaskId(run.taskId()).setLeaseOwner(run.leaseOwner()).setFinal(run.finalHandback());
            for (StepReport s : run.steps()) one.addSteps(Wire.stepResult(s));
            for (com.wiggle.core.criteria.QueueCriteria c : run.criteria()) one.addCriteria(Wire.criteria(c));
            req.addRuns(one);
        }
        ReportStepsResult res = call(() -> stub.reportSteps(req.build()));
        Map<String, RunOutcome> out = new java.util.LinkedHashMap<>();
        for (com.wiggle.proto.RunOutcome r : res.getResultsList()) {
            out.put(r.getTaskId(), r.getErrorStatus() == 0 && r.hasApplied()
                    ? new RunOutcome(Wire.reportResult(r.getApplied()), 0, null)
                    : new RunOutcome(null, r.getErrorStatus(), r.getError()));
        }
        return out;
    }

    private interface Call<T> { T run(); }

    // Every client and worker operation routes through call(), so the shared UNAVAILABLE retry
    // ({@link RpcRetry}) covers them all — a call issued while the server is momentarily gone (restart /
    // failover) rides out the outage. Permanent errors map straight through; exhausted retries map to
    // WiggleApiException(status 0), as before.
    private <T> T call(Call<T> call) {
        try {
            return RpcRetry.retrying(call::run);
        } catch (RetriesExhaustedException ex) {
            StatusRuntimeException last = RpcRetry.lastStatus(ex);
            String desc = last != null ? last.getStatus().getDescription() : "unavailable";
            throw new WiggleApiException(0, "server unavailable after " + RpcRetry.maxAttempts()
                    + " attempts: " + desc, last != null ? last : ex);
        } catch (StatusRuntimeException e) {
            throw mapStatus(e);
        }
    }

    private static WiggleApiException mapStatus(StatusRuntimeException e) {
        return new WiggleApiException(statusCode(e.getStatus()), e.getStatus().getDescription() != null
                ? e.getStatus().getDescription() : e.getMessage(), e);
    }

    private static int statusCode(Status status) {
        return switch (status.getCode()) {
            case INVALID_ARGUMENT -> 400;
            case UNAUTHENTICATED -> 401;
            case PERMISSION_DENIED -> 403;
            case NOT_FOUND -> 404;
            case FAILED_PRECONDITION, ALREADY_EXISTS -> 409;
            case UNAVAILABLE, DEADLINE_EXCEEDED -> 0;
            default -> 500;
        };
    }

    private static void sleep(long millis) {
        try {
            Thread.sleep(millis);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    /** Stops the worker, letting its in-flight steps finish and report, then closes the channel. */
    @Override public void close() {
        synchronized (workerLock) {
            if (worker != null) worker.close();
        }
        channel.shutdownNow();
        try {
            channel.awaitTermination(1, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    public static final class WiggleApiException extends RuntimeException {
        private static final long serialVersionUID = 1L;

        private final int status;

        public WiggleApiException(int status, String message) { this(status, message, null); }

        public WiggleApiException(int status, String message, Throwable cause) {
            super(message, cause);
            this.status = status;
        }

        public int status() { return status; }

        public boolean isClientError() { return status >= 400 && status < 500; }
    }
}
