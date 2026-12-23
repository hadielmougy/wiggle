package com.wiggle.server.store;

import com.wiggle.core.Doc;
import com.wiggle.core.InstanceStatus;
import com.wiggle.core.NodeKind;
import com.wiggle.core.TokenStatus;
import com.wiggle.core.criteria.Op;
import com.wiggle.server.auth.Scope;

import java.util.List;
import java.util.Map;

/** Mutable storage rows. Deliberately dumb structs -- all invariants live in the engine. */
public final class Rows {
    private Rows() {}

    public static final class Instance implements Cloneable {
        public String id;
        public String workflow;
        public int version;
        public String correlationId;
        public InstanceStatus status = InstanceStatus.RUNNING;
        public String terminationReason;
        public String error;
        public Doc context = Doc.EMPTY;
        /** When this instance is a sub-workflow: the parent's waiting token; null otherwise. */
        public String parentTokenId;
        public long createdAt;
        public long updatedAt;
        public long revision;

        @Override public Instance clone() {
            try { return (Instance) super.clone(); } catch (CloneNotSupportedException e) { throw new AssertionError(e); }
        }
    }

    public static final class Token implements Cloneable {
        public String id;
        public String instanceId;
        public String workflow;
        public int version;
        public String nodeId;
        public NodeKind kind;
        public TokenStatus status = TokenStatus.READY;
        public String activity;
        public String queue;
        public int attempt;
        /** Earliest time this token may be dispatched (or the timer fire time). */
        public long availableAt;
        /** When the token's instance started: dispatch serves older instances first. */
        public long instCreatedAt;
        /** The instance's correlation id, or null; copied so queue criteria need no join. */
        public String correlationId;
        /** The flow's declared attributes as read from this step's context when it became ready,
         *  by name; null when not read (the flow declares none, or the store did not load them). */
        public java.util.Map<String, Object> attributes;
        /** Set when {@link #attributes} must be written with the token's next write. */
        public boolean attributesChanged;
        public String leaseOwner;
        public long leaseExpiresAt;
        /** Comma separated stack of enclosing fork groups; last element is innermost. */
        public String joinStack = "";
        /**
         * The engine's bookkeeping for this token: the nesting stack (each frame carrying that
         * branch's private view of the context), loop counts, and any inputs staged for a combine.
         * Never null -- {@link TokenPayload#EMPTY} outside every scope. Stores encode it through
         * {@link PayloadCodec}; nothing above the store sees its serialised form.
         */
        public TokenPayload payload = TokenPayload.EMPTY;
        /** The payload object a store last read into or wrote from this row, and the transaction
         *  that did so; null when it has not been through one. While {@link #payload} is still
         *  this same object, an update in that same transaction may leave the stored payload
         *  column as it is. Any other transaction writes it: the one that recorded it may have
         *  rolled back. */
        public TokenPayload storedPayload;
        public Object storedIn;
        /** Set on a compensation token: the comp-log entry its undo settles. Null on forward work,
         *  which is what tells the two apart. */
        public Long compSeq;
        public String lastError;
        /** When the step ran. A worker-run step is stamped by the server: claimed, then settled.
         *  A locally-chained step carries its own clock instead, since the server only
         *  sees the flush. Null when the step was not timed. */
        public Long startedAt;
        public Long finishedAt;
        /** What the step ran with and what it returned, as JSON for an operator to inspect (see
         *  {@code StepIo}); null where nothing was recorded. A task's null output left the context
         *  as it was; a predicate's output is its branch. */
        public String stepInput;
        public String stepOutput;
        public long createdAt;
        public long updatedAt;

        /** The innermost fork group: the join stack's last segment, or null when unscoped. */
        public String currentJoinGroup() {
            if (joinStack == null || joinStack.isEmpty()) return null;
            int i = joinStack.lastIndexOf(',');
            return i < 0 ? joinStack : joinStack.substring(i + 1);
        }

        /** The fork group at {@code depth} in the join stack, outermost 0. */
        public String joinGroupAt(int depth) {
            return joinStack.split(",")[depth];
        }

        /** The token that spawned {@code group}: a static fork's group is its id, a dynamic one's "id#n". */
        public static String forkTokenOf(String group) {
            int hash = group.lastIndexOf('#');
            return hash < 0 ? group : group.substring(0, hash);
        }

        public String popJoinStack() {
            if (joinStack == null || joinStack.isEmpty()) return "";
            int i = joinStack.lastIndexOf(',');
            return i < 0 ? "" : joinStack.substring(0, i);
        }

        public String pushJoinStack(String group) {
            return (joinStack == null || joinStack.isEmpty()) ? group : joinStack + "," + group;
        }

        /** The attempt number a dispatch reports: {@code attempt} counts finished tries, so the
         *  one about to run is the next. */
        public int nextAttempt() {
            return attempt + 1;
        }

        /** The lease this token holds has run out: it is leased, the lease had an expiry, and that
         *  expiry has passed. A zero expiry means no lease was ever taken, not one long overdue. */
        public boolean hasExpiredLeaseAt(long now) {
            return status == TokenStatus.RUNNING && leaseExpiresAt > 0 && leaseExpiresAt < now;
        }

        public boolean isActive() {
            return status.active();
        }

        @Override public Token clone() {
            try { return (Token) super.clone(); } catch (CloneNotSupportedException e) { throw new AssertionError(e); }
        }
    }

    public static final class ServerNode implements Cloneable {
        public String id;
        public String name;
        public long firstHeartbeat;
        public long lastHeartbeat;
        public int workers;
        public boolean leader;
        /** The newest storage-topology generation this node has loaded; 0 when it runs without one. */
        public long topologyGeneration;

        @Override public ServerNode clone() {
            try { return (ServerNode) super.clone(); } catch (CloneNotSupportedException e) { throw new AssertionError(e); }
        }
    }

    /**
     * A recurring start, leader-driven. Cadence is either a fixed interval
     * ({@code intervalMillis > 0}) or a cron expression ({@code cron != null}, evaluated in UTC).
     */
    public static final class Schedule implements Cloneable {
        public String id;
        public String workflow;
        public long intervalMillis;
        public String cron;
        public Doc context = Doc.EMPTY;
        public long nextFireAt;
        public long createdAt;

        @Override public Schedule clone() {
            try { return (Schedule) super.clone(); } catch (CloneNotSupportedException e) { throw new AssertionError(e); }
        }
    }

    /** One compensable step's completion record: the reverse pass runs these newest-first.
     *  {@code input}/{@code result} are the step's snapshots (as received / as left), captured
     *  atomically with the completion — see docs/saga-compensation.md §4. */
    public static class CompLog implements Cloneable {
        public String instanceId;
        public long seq;
        public String nodeId;
        public String activity;
        public String queue;
        public Doc input;
        public Doc result;
        public boolean compensated;

        @Override public CompLog clone() {
            try { return (CompLog) super.clone(); } catch (CloneNotSupportedException e) { throw new AssertionError(e); }
        }
    }

    /** A task's instance, locked, and the task as it stands under that lock. */
    public record LockedTask(Instance inst, Token token) { }

    /**
     * A snapshot of the dispatchable backlog: how many worker-dispatched tokens (TASK/PREDICATE)
     * are READY and due right now, and the {@code availableAt} of the oldest of them (0 if none).
     * Read-only, so unlike the row classes above this is a plain record.
     */
    public record QueueDepth(int readyCount, long oldestAvailableAt) { }

    /** A shard the cluster has used, as the registry on the home shard remembers it. {@code retiredAt}
     *  is null until it is retired. */
    public record ShardRecord(int shardId, ShardState state, long firstSeen, Long retiredAt) { }

    /**
     * One slice of the dispatchable backlog, grouped by what decides who may claim it: the queue a
     * token sits on, and the (workflow, version) a worker must serve to be allowed it. The console
     * uses this to show work that no running worker can pick up -- a queue nobody polls, or a version
     * every worker has scoped itself out of.
     */
    public record BacklogSlice(String workflow, int version, String queue,
                               int readyCount, long oldestAvailableAt) { }

    /**
     * One entry of the event log. {@code seq} is assigned by the store on append (0 before);
     * {@code payloadVer} is the persisted envelope version of {@code payload}, a JSON object.
     * {@code nodeId} names the step a handler emitted the event from, and is null for the
     * engine's own lifecycle entries.
     */
    public record Event(long seq, String instanceId, String workflow, int version, String correlationId,
                        String type, String nodeId, int payloadVer, String payload, long createdAt) { }

    /**
     * A command written into the backlog (spec chapter 87 §4): pending until its partition's owner
     * applies it. {@code queues} is the caller's encoded queue filter; null serves every queue.
     */
    public record Command(String id, int partition, String instanceId, int kind, String receiverNode,
                          byte[] payload, byte[] queues) { }

    /** A pending backlog row as its owner reads it, in {@code seq} order. */
    public record PendingCommand(String id, long seq, String instanceId, int kind, String receiverNode,
                                 byte[] payload, byte[] queues) { }

    /** A backlog row's outcome, written in the transaction that applied it. */
    public record CommandResult(String id, byte[] result) { }

    /**
     * One consumer's place in the event log: every event with seq at or below {@code ackedSeq}
     * has been acknowledged and may be trimmed. {@code lastSeen} is when the consumer last polled.
     */
    public record EventCursor(String consumer, long ackedSeq, long lastSeen, long createdAt) { }

    /**
     * A portal account on the auth shard. {@code hash} is a PBKDF2-HMAC-SHA256 key derived from the
     * password over {@code salt} with {@code iterations} rounds, both Base64; a disabled account
     * cannot sign in.
     */
    public record AuthUser(String name, String hash, String salt, int iterations, boolean disabled,
                           long createdAt, long updatedAt) { }

    /** A named set of permissions. A built-in role exists on every deployment and cannot be deleted. */
    public record AuthRole(String name, java.util.Set<String> permissions, boolean builtin,
                           long createdAt, long updatedAt) {
        public AuthRole {
            permissions = java.util.Set.copyOf(permissions);
        }
    }

    /**
     * A machine credential bound to a role: an API key, stored as {@code keyHash} (SHA-256 of the
     * key), or a client certificate subject. {@code expiresAt} is null when it does not expire.
     */
    public record AuthCredential(String id, String kind, String keyHash, String subject, String role,
                                 long createdAt, Long expiresAt) {
        public static final String API_KEY = "API_KEY";
        public static final String MTLS = "MTLS";
    }

    /**
     * An instance as the search shards hold it: derived from its instance shard, never the source of
     * truth. {@code text} is what full-text queries match; {@code updatedAt} is the instance's own, so
     * an older copy never replaces a newer one. {@code attributes} are the values its flow declares
     * for search, by name: a String, Long, BigDecimal or Boolean.
     */
    public record SearchDoc(String instanceId, String workflow, int version, String status, String correlationId,
                            String text, long createdAt, long updatedAt, Map<String, Object> attributes) {
        public SearchDoc {
            attributes = attributes == null ? Map.of() : Map.copyOf(attributes);
        }

        public SearchDoc(String instanceId, String workflow, int version, String status, String correlationId,
                         String text, long createdAt, long updatedAt) {
            this(instanceId, workflow, version, status, correlationId, text, createdAt, updatedAt, Map.of());
        }
    }

    /**
     * A condition on a declared search attribute: {@code value} (a String, Long, BigDecimal or
     * Boolean) compared with {@code op}, one of EQUAL, LESS_THAN, LESS_THAN_OR_EQUAL, GREATER_THAN or
     * GREATER_THAN_OR_EQUAL. A text or boolean attribute is compared for equality only; an attribute
     * of another type than {@code value}, or absent, does not match.
     */
    public record AttrFilter(String name, Op op, Object value) {
        public AttrFilter {
            if (name == null || name.isBlank()) throw new IllegalArgumentException("an attribute filter needs a name");
            if (op == null) throw new IllegalArgumentException("attribute '" + name + "' needs an operator");
            if (!(value instanceof String || value instanceof Boolean || value instanceof Long
                    || value instanceof java.math.BigDecimal)) {
                throw new IllegalArgumentException("attribute '" + name + "' compares with a String, Long, BigDecimal "
                        + "or Boolean, got " + (value == null ? "null" : value.getClass().getSimpleName()));
            }
            boolean ordered = op == Op.LESS_THAN || op == Op.LESS_THAN_OR_EQUAL
                    || op == Op.GREATER_THAN || op == Op.GREATER_THAN_OR_EQUAL;
            if (op != Op.EQUAL && !ordered) {
                throw new IllegalArgumentException("attribute '" + name + "' cannot be compared with " + op);
            }
            if (ordered && !(value instanceof Long || value instanceof java.math.BigDecimal)) {
                throw new IllegalArgumentException("attribute '" + name + "' is ordered only when numeric");
            }
        }
    }

    /**
     * A search: the words {@code text} must all contain (blank: any document), and filters applied
     * inside each shard's query. {@code workflows} null means every workflow ({@link Scope#ALL}); {@code from}/{@code to}
     * bound {@code updatedAt}, null for open. {@code attributes} must all hold; they are declared per
     * flow, so they need {@code workflows} to be exactly one name.
     */
    public record SearchQuery(String text, Scope workflows, String status, Long from, Long to,
                              int limit, List<AttrFilter> attributes) {
        public static final int MAX_ATTRIBUTE_FILTERS = 8;

        public SearchQuery {
            if (limit <= 0) throw new IllegalArgumentException("a search returns at least one hit: " + limit);
            if (workflows == null) workflows = Scope.ALL;
            attributes = attributes == null ? List.of() : List.copyOf(attributes);
            if (attributes.size() > MAX_ATTRIBUTE_FILTERS) {
                throw new IllegalArgumentException("a search filters on at most " + MAX_ATTRIBUTE_FILTERS
                        + " attributes, got " + attributes.size());
            }
            if (!attributes.isEmpty() && !(workflows.names().size() == 1 && workflows.prefixes().isEmpty())) {
                throw new IllegalArgumentException("attribute filters need exactly one workflow");
            }
        }

        public SearchQuery(String text, Scope workflows, String status, Long from, Long to, int limit) {
            this(text, workflows, status, from, to, limit, List.of());
        }

        /** The one workflow the attribute filters apply to. */
        public String attributeWorkflow() {
            return workflows.names().iterator().next();
        }
    }

    /** One match, best first by {@code score}, then newest. */
    public record SearchHit(SearchDoc doc, double score) { }

    /** A signed-in session. Only a hash of its token is stored, so a read of the table signs no one in. */
    public record AuthSession(String idHash, String user, long expiresAt, long createdAt) { }

    /**
     * One change to accounts, roles or sessions: who made it, what it was, and what it named.
     * {@code seq} is assigned by the store on append (0 before). Every node reads the entries after
     * the last it saw to drop what it has cached about {@code target}.
     */
    public record AuthAudit(long seq, long at, String actor, String action, String target, String detail) { }

    /** One settled, timed step: how long it ran, and how long it waited to be claimed (zero for a
     *  step reported after the fact, which was never queued). What the statistics are computed from. */
    public record StepDuration(String nodeId, long millis, long waitMillis) { }
}
