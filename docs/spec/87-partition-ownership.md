# 87 — Partition ownership (proposed, spike)

← [Sharding](85-sharding.md) · [Index](00-index.md) · Next: [Operations](90-ops.md)

**Status: proposed, spike.** Nothing in this chapter is implemented. Every requirement here is
*unverified* ([WGL-GEN-001](00-index.md)) until the change that builds it names its test. Where this
chapter and the rest of the suite disagree, the rest of the suite describes the code as it is today.
The chapter is written to be built as a spike behind a flag ([§9](#9-the-spike)); whether it becomes
the default is decided by the spike's results ([§10](#10-go--no-go)).

On a 16 vCPU Cloud SQL primary the ceiling is 9,600 steps/s (1,200 instances/s) with the database at
only 63% CPU. The limit there is time spent waiting on instance locks: the two branches of a fork
finish together, and the second one's report waits for the first one's commit (`README.md`, "The
database sets the ceiling"). This chapter specifies **partition ownership through a command
backlog**. A client sends a write to any server node. That node records it in a backlog table on the
instance's shard and waits. The one node that owns the instance's partition applies its partitions'
backlog in batches, in order, many commands per transaction, and records each command's result in
the same transaction. The receiving node then answers its client. Nodes never call each other: the
database is the only channel between them, and writers to one instance no longer contend for its row
lock, because there is only one.

## 1. Model

| Term | Meaning |
|---|---|
| **partition** | A fixed slice of one instance shard's instances, numbered `0 .. P-1`. Every instance minted while partitioning is on belongs to exactly one. |
| **owner** | The one server node allowed to apply writes to a partition's instances. |
| **epoch** | A counter on a partition's ownership row, advanced on every change of owner. |
| **fence** | The check, at the start of every owner transaction, that the owner's epoch is still the partition's epoch. |
| **command** | One write request from a client: report, fail, signal or cancel, identified by a request id. |
| **backlog** | The `wf_command` table on each instance shard: one row per command, pending until its owner applies it, then done with its result. |
| **receiver** | The node a command arrived at. It writes the command's row, waits for it to be done, and answers the client. |
| **batch** | The pending commands an owner reads for one partition and applies in one transaction. |
| **legacy instance** | An instance whose id carries no partition: minted before partitioning was on. |

**WGL-PART-001** (MUST) With partitioning off (`WIGGLE_PARTITIONS=0`, the default) the server MUST
behave exactly as it does today: no partition segment is minted, no ownership or backlog rows are
read or written, and every write takes the instance lock ([WGL-STOR-003](80-storage.md)).

**WGL-PART-002** (MUST) With partitioning on, every write to a partitioned instance — the instance
row, its tokens, its comp-log, its events — MUST be applied by that partition's owner, inside a
fenced owner transaction ([§3](#3-ownership-and-fencing)). No other path may write those rows,
except the start of [WGL-PART-012](#2-partitioned-ids) and the token-row writes listed in
[WGL-PART-042](#4-the-command-backlog).

**WGL-PART-003** (MUST) The database MUST remain the source of truth. A receiver MUST NOT answer a
command before the transaction that applied it has committed, and an owner MUST NOT keep any state
between batches that a new owner would need to read from anywhere but the database.

**WGL-PART-004** (MUST) Partitioning MUST NOT change the engine semantics of
[chapter 30](30-engine.md): a workflow run under an owner produces the same tokens, transitions,
events and outcomes as the same run under the instance lock.

**WGL-PART-005** (MUST) This chapter amends [WGL-SHARD-005](85-sharding.md#1-model) for partitioned
instances: any node still accepts any request, but only the owner applies it. It amends
[WGL-OPS-026](90-ops.md) only if the spike shows that nodes then raise throughput.

**WGL-PART-006** (MUST) Server nodes MUST NOT call each other to apply, forward or answer a command.
Everything one node needs from another — a command to apply, a result to return, a wake-up — MUST
pass through the shard's database.

## 2. Partitioned ids

**WGL-PART-010** (MUST) A partitioned id MUST be `{prefix}.s{shard}.p{partition}.{ulid}`: the
shard segment of [WGL-SHARD-010](85-sharding.md#21-format), then the partition in decimal without
padding. An id without a `p` segment is a legacy id.

**WGL-PART-011** (MUST) A token's partition MUST equal its instance's, and a child instance MUST be
minted in its parent's partition, as [WGL-SHARD-013](85-sharding.md#21-format) and
[WGL-SHARD-014](85-sharding.md#21-format) already require for the shard. A parent and its children
therefore always share an owner, so completing a child may still resume its parent in the same
transaction.

**WGL-PART-012** (MUST) A root instance MUST be started by the node that received the start, in its
own transaction, without a backlog row and without the fence: an instance that has not committed has
no other writer. The node MUST mint it into a partition chosen uniformly at random on the chosen
shard. Every later write to the instance goes through its owner.

**WGL-PART-013** (MUST) The partition in an id MUST be read back verbatim on every route. Routing
MUST NOT consult the database to find an id's partition.

**WGL-PART-014** (MUST) `P` MUST be fixed per shard for the shard's lifetime and recorded on the
home shard. A node configured with a different `P` for a shard MUST refuse to start. Changing `P` is
out of scope ([§11](#11-out-of-scope)).

**WGL-PART-015** (MUST) Client libraries that read ids MUST accept the `p` segment and MUST NOT
interpret it. The shared fixtures (`conformance/shard-ids-v1.json`) MUST gain cases for it.

**WGL-PART-016** (MUST) Legacy instances MUST keep the locked path: any node applies their writes
under the instance lock, as today, until they finish or are purged.

## 3. Ownership and fencing

The ownership table lives on each instance shard, beside the instances it governs:

```sql
CREATE TABLE wf_partition_owner (
  partition   INT          NOT NULL PRIMARY KEY,
  owner_node  VARCHAR(128),
  epoch       BIGINT       NOT NULL,
  lease_until BIGINT       NOT NULL
);
```

**WGL-PART-020** (MUST) The leader ([chapter 90 §2](90-ops.md)) MUST assign every partition of
every instance shard to a live node from `wf_node`, by rendezvous hashing over the live node ids, so
a node joining or leaving moves only its own share.

**WGL-PART-021** (MUST) Assigning a partition MUST set `owner_node`, advance `epoch` by one, and set
`lease_until`, in one statement. The owner MUST renew `lease_until` before it lapses
(`WIGGLE_PARTITION_LEASE_MILLIS`, default 10,000; renewed every third of it). A partition whose
lease has lapsed MUST be reassigned by the leader.

**WGL-PART-022** (MUST) Every owner transaction MUST begin with the fence:
`SELECT epoch FROM wf_partition_owner WHERE partition = ? FOR SHARE`, and MUST roll back without
writing when the epoch read differs from the one the owner holds.

**WGL-PART-023** (MUST) A reassignment's `UPDATE` MUST conflict with the fence's share lock, so it
waits for any owner transaction in flight and every later transaction of the old owner fails its
fence. Two owners MUST NOT both commit writes for one partition under different epochs.

**WGL-PART-024** (MUST) An owner whose fence fails, or whose renewal fails, MUST stop applying that
partition at once. Its pending rows MUST stay in the backlog untouched, for the next owner to apply;
nothing is answered on their behalf.

**WGL-PART-025** (SHOULD) The fence SHOULD be the only statement partitioning adds to a batch beyond
those of [WGL-PART-031](#5-the-owner), so its cost falls per batch, not per step.

## 4. The command backlog

The backlog lives on each instance shard, beside the instances it governs:

```sql
CREATE TABLE wf_command (
  id            VARCHAR(64)  NOT NULL PRIMARY KEY,  -- the client's request id
  seq           BIGINT       GENERATED ALWAYS AS IDENTITY,
  partition     INT          NOT NULL,
  instance_id   VARCHAR(128) NOT NULL,
  kind          SMALLINT     NOT NULL,              -- report, fail, signal, cancel
  receiver_node VARCHAR(128),                       -- NULL: no caller waits
  payload       BYTEA        NOT NULL,
  status        SMALLINT     NOT NULL,              -- 0 pending, 1 done
  result        BYTEA,
  done_at       BIGINT
);
CREATE INDEX wf_command_pending ON wf_command (partition, seq) WHERE status = 0;
CREATE INDEX wf_command_done    ON wf_command (partition, done_at) WHERE status = 1;
```

**WGL-PART-060** (MUST) A node that receives a command for a partitioned instance MUST insert one
row for it into the instance shard's backlog, with the partition read from the id
([WGL-PART-013](#2-partitioned-ids)), itself as `receiver_node` and the client's request id as `id`,
and MUST then wait for the row to be done ([§6](#6-answers)). A command no caller waits for — an
event trigger, a leader sweep — MUST be inserted with `receiver_node` `NULL`.

**WGL-PART-061** (MUST) A receiver MUST insert the commands that arrive while its previous insert
for the same shard is in flight as one multi-row `INSERT` in one transaction, up to
`WIGGLE_COMMAND_INSERT_MAX` rows, so the backlog costs one statement and one commit per group of
commands, not per command.

**WGL-PART-062** (MUST) The insert transaction MUST issue one `NOTIFY wiggle_command` carrying the
distinct partitions of its rows, each with the lowest `seq` it inserted there, delivered on commit.
Owners `LISTEN` on that channel and ignore partitions they do not own.

**WGL-PART-063** (MUST) A command whose request id already has a row MUST NOT get a second row. The
receiver MUST read the existing row instead: a done row is answered from its `result` at once; a
pending row has its `receiver_node` set to the new receiver, which then waits for it as for its own.

**WGL-PART-064** (MAY) A receiver that owns the command's partition MAY hand the command to its own
next batch in memory and write no row. The batch's commit is then the command's only record, and a
retry of it is safe by [WGL-ENG-064](30-engine.md), not by [WGL-PART-063](#4-the-command-backlog).

**WGL-PART-065** (MUST) A receiver MUST wait on at most `WIGGLE_COMMAND_INFLIGHT_MAX` commands
(default 4,096). A command beyond that MUST be answered at once with `RESOURCE_EXHAUSTED` and MUST NOT
be inserted.

**WGL-PART-066** (MUST) A done row MUST be kept for `WIGGLE_COMMAND_RETENTION_MILLIS` (default
60,000), so a retry within that window is answered from the row, and then deleted by its
partition's owner in batches. A retry after that is applied again and meets the conflict check of
[WGL-ENG-064](30-engine.md).

**WGL-PART-067** (MUST) Every statement on `wf_command` MUST be served by its primary key or one of
its two partial indexes. `NoTableScanTest` MUST cover the table.

**WGL-PART-068** (MUST) A statement that names rows by `id` MUST NOT also filter on `status`. A
`status = 0` or `status = 1` predicate matches a partial index's, and PostgreSQL may then scan that
index, with every dead entry in it, in place of the primary key. A caller that must know a row's
status reads it and decides in code. A test MUST check that each such statement's plan uses the
primary key, which `NoTableScanTest`, looking only for whole-table scans, does not.

**WGL-PART-069** (SHOULD) `wf_command` SHOULD be vacuumed by count of dead rows
(`autovacuum_vacuum_scale_factor = 0`, a threshold of a few thousand), not by their share of the
table: every row is updated once and deleted once, so the table is mostly dead rows whatever its
size.

**WGL-PART-042** (MUST) These writes stay out of the backlog, protected by the token row lock they
already take:

| Call | Why it stays |
|---|---|
| `PollTasks` claim | `FOR UPDATE SKIP LOCKED` on `READY` token rows ([chapter 80](80-storage.md)) |
| `HeartbeatTask` | writes one `RUNNING` token row's lease |
| `StartInstance` | a new instance has no other writer ([WGL-PART-012](#2-partitioned-ids)) |

Every other write of a partitioned instance — `ReportSteps`, `FailTask`, `SignalInstance`,
`CancelInstance`, the portal's cancel and retry, event triggers — MUST go through the backlog.

## 5. The owner

**WGL-PART-030** (MUST) An owner MUST apply at most one batch per owned partition at a time. Batches
of different partitions MAY run concurrently.

**WGL-PART-031** (MUST) A batch MUST be: open one transaction on the partition's shard; fence; read
up to `WIGGLE_PARTITION_BATCH_MAX` pending rows of the partition (default 64) in `seq` order with
one statement, together with any commands handed over in memory
([WGL-PART-064](#4-the-command-backlog)); apply each command in that order through a write-buffering
view (`BufferedTx`); mark every row done with its result in one statement; notify
([WGL-PART-070](#6-answers)); flush; commit. The rows are read without a row lock: the fence already
excludes every other writer.

**WGL-PART-032** (MUST) Commands in one batch MUST each see the writes of the commands before them,
including two commands for the same instance. The batch MUST NOT refuse a command for sharing an
instance, a mode or a parent with another, as the lock-based cross-instance batch does today
(`LocalAsyncBatch`).

**WGL-PART-033** (MUST) A command the engine rejects (not found, lease mismatch, conflict) MUST be
marked done with the rejection as its result, without rolling the batch back. A batch that throws
for any other reason MUST roll back and be replayed one command per transaction, each fenced and
each marking its own row, so the broken command fails alone.

**WGL-PART-034** (MUST) The engine's write entry points — report, fail, signal, cancel, and the
sweep actions of [§7](#7-sweeps) — MUST each be callable against a transaction the caller already
holds, so an owner applies a batch without opening a nested transaction.

**WGL-PART-035** (MAY) Inside a fenced owner transaction, `Tx.lockInstance` MAY read the instance
without a row lock ([§9](#9-the-spike), variant B3). It MUST keep the row lock on the legacy path.

**WGL-PART-039** (MUST) An owner whose batch commit has an unknown outcome (`AMBIGUOUS`,
[WGL-STOR-080](80-storage.md)) MUST read the batch's rows back before applying anything more: rows
marked done committed with their effects, and rows still pending did not and are applied by the next
batch. A command handed over in memory has no row, and its caller MUST be answered as the locked path
answers an unknown commit today ([WGL-API-007](70-api.md#1-general-rules)).

**WGL-PART-044** (MUST) An owner MUST start a batch for a partition when a `wiggle_command`
notification names it, and also every `WIGGLE_COMMAND_POLL_MILLIS` (default 50) while the partition
has pending rows or its listening connection has dropped, so a lost notification delays a command
and never strands it.

**WGL-PART-045** (MUST) An owner MUST read a partition's pending rows only above a watermark: the
highest `seq` it has read there. A read from the lowest `seq` walks the dead index entries that every
done and deleted row leaves, and costs more the longer the partition has run. The owner MUST read
from the lowest pending row instead when it takes the partition, every
`WIGGLE_COMMAND_RESCAN_MILLIS` (default 60,000), and after a commit of unknown outcome.

**WGL-PART-046** (MUST) A row MUST NOT be stranded below the watermark. A `seq` is assigned when a row
is inserted, not when it commits, so with more than one receiver inserting into a shard, a row can
commit after a row with a higher `seq` has been read. An owner notified of a partition's lowest
inserted `seq` ([WGL-PART-062](#4-the-command-backlog)) at or below its watermark MUST read from that
`seq` next. A receiver that inserts a shard's rows one transaction at a time, as one node does,
commits them in `seq` order, and the rescan of [WGL-PART-045](#5-the-owner) covers a lost
notification.

## 6. Answers

**WGL-PART-070** (MUST) A batch MUST issue one `NOTIFY wiggle_done` carrying the distinct receivers
of its rows, delivered on commit. A batch MUST NOT notify once per command.

**WGL-PART-071** (MUST) A receiver MUST `LISTEN` on `wiggle_done` on each instance shard. When a
notification names it, and every `WIGGLE_COMMAND_POLL_MILLIS` while it waits on any command, it MUST
read the done rows among the commands it waits on with one statement, and answer each one.

**WGL-PART-072** (MUST) An answer MUST carry exactly what the locked path would have answered: the
same status and the same result.

**WGL-PART-073** (MUST) A receiver MUST NOT delete a row it answered; retention
([WGL-PART-066](#4-the-command-backlog)) does. A done row nobody waits for any longer — its receiver
restarted, its client gave up — is left for retention.

**WGL-PART-074** (MUST) A failed node MUST lose nothing. Its partitions' pending rows are applied by
their next owner; the commands it was receiving are retried by their clients through any node
([WGL-PART-063](#4-the-command-backlog)).

### 6.1 The client

**WGL-PART-075** (SHOULD) A client SHOULD send commands on one bidirectional `Commands` stream per
server connection, each carrying a request id the client mints (a ULID), and receive one `Applied`
event per command on the same stream, with the request id and the answer of
[WGL-PART-072](#6-answers).

**WGL-PART-076** (MUST) A client MUST wake each waiting call from a dispatcher thread that matches an
`Applied` event's request id to its waiting call. The thread reading the stream MUST NOT run handler
code.

**WGL-PART-077** (MUST) When a stream breaks, a client MUST resend every command it has no answer
for, each with its original request id, on a new stream to any node.

**WGL-PART-078** (MUST) The unary RPCs (`ReportSteps`, `FailTask`, `SignalInstance`,
`CancelInstance`) MUST keep working, with an optional `request_id`. A unary call without one gets a
request id minted by the receiver, so its retries are safe by [WGL-ENG-064](30-engine.md) only.

**WGL-PART-079** (MAY) With partitioning off, a node MAY serve the `Commands` stream too, answering
each command when the locked path commits it.

## 7. Sweeps

**WGL-PART-050** (MUST) For partitioned instances, the owner MUST run the clock-driven sweeps of its
own partitions — due timers, due retries, due signal deadlines, expired leases — inside its own
batches, without backlog rows. The leader MUST run them only for legacy instances.

**WGL-PART-051** (MUST) `wf_token` MUST carry the partition, indexed with the columns each sweep
scans, so an owner's sweep reads only its own partitions. A token of a legacy instance carries `-1`,
and the leader's sweeps read only those.

**WGL-PART-053** (MUST) For one lease length after an owner takes a partition, its expired-lease
sweep MUST spare a task claimed before it took the partition, as the leader does after it takes over:
a lease that ran out while no owner applied anything is no evidence that its worker died.

**WGL-PART-054** (MUST) A cancel MUST cascade to the instance's children as one cancel command per
child, submitted once the parent's command is done, as the locked path cancels each child in a
transaction of its own. A child shares its parent's partition ([WGL-PART-011](#2-partitioned-ids)),
so a child that finishes resumes its parent inside its own owner's batch, with no command.

**WGL-PART-052** (MUST) Schedules, event retention, search indexing and instance retention MUST stay
with the leader: they start new instances or delete finished ones, and neither needs an owner.

## 8. Configuration

| Variable | Default | Meaning |
|---|---|---|
| `WIGGLE_PARTITIONS` | `0` | Partitions per instance shard. `0` turns partitioning off. |
| `WIGGLE_PARTITION_LEASE_MILLIS` | `10000` | Ownership lease. |
| `WIGGLE_PARTITION_BATCH_MAX` | `64` | Commands per batch. |
| `WIGGLE_COMMAND_INSERT_MAX` | `256` | Rows per backlog insert. |
| `WIGGLE_COMMAND_INFLIGHT_MAX` | `4096` | Commands one receiver waits on before it refuses more. |
| `WIGGLE_COMMAND_POLL_MILLIS` | `50` | Fallback poll for owners and receivers when a notification is lost. |
| `WIGGLE_COMMAND_RETENTION_MILLIS` | `60000` | How long a done row answers retries. |
| `WIGGLE_COMMAND_RESCAN_MILLIS` | `60000` | How often an owner reads a partition's backlog from its lowest pending row. |
| `WIGGLE_PARTITION_VARIANT` | `b3` | Spike only: `b1`, `b2` or `b3` ([§9](#9-the-spike)). |

## 9. The spike

*Non-normative.* What the spike has measured, what it builds next, and in what order.

### 9.1 Phase 1: in-memory mailboxes on one node

Built on draft PR #348 (spike branch `spike/partition-report-path`), before this revision: one
server node, `ReportSteps` routed through an in-memory mailbox per partition, the row lock kept,
no backlog, no ownership. C0 applied one report per transaction; C1 a whole batch per transaction.
Measured on 16 vCPU Cloud SQL with a 16 vCPU worker VM, 2026-12-22 and 2026-12-23:

| Run | Sustains | Mean batch | `lockTask` mean |
|---|---|---|---|
| off (today's locked path) | 1,600–1,800 instances/s | — | 5.2 ms |
| C0, 64 partitions | 1,600–1,800 | 9.1 | 0.8 ms |
| C1, 64 partitions, batch max 64 | 1,800–2,000 (14,400–16,000 steps/s) | 9.9 | 2.6 ms |
| C1, batch max 256, linger 500 µs | same as C1 at batch max 64 | 9.3 | 2.6 ms |
| C1, batch max 256, linger 2,000 µs | same, with higher latency at every rate | 9.8 | 3.4 ms |
| C1, 16 partitions | below 1,200 | 6 | 0.11 ms |

The first three rows are one environment (2026-12-22). The last three are a second environment
(2026-12-23), on which C1 at batch max 64 was rerun as their baseline: it sustained just under 1,800
instances/s there, with `lockTask` at 2.1 ms.

What it showed:

- Group commit is worth 1.1–1.25× over the same rig's locked path, short of the 1.5× of
  [§10](#10-go--no-go).
- Batches never reach the batch limit, and lingering only adds latency: a batch is as big as what
  arrives at its partition during the previous batch's transaction.
- With 16 partitions nothing was saturated — lock waits nearly gone, every CPU below 70% — and
  throughput fell. A batch is bound by the round trips of its statements, which run one after
  another, and one partition runs one batch at a time. The backlog of [§4](#4-the-command-backlog)
  is therefore only affordable with its statements per batch, not per command
  ([WGL-PART-061](#4-the-command-backlog), [WGL-PART-031](#5-the-owner)), and the next lever is
  fewer round trips per batch, which B3 and statement batching give.

Raw results of the 2026-12-22 runs: `deploy/gcp/measurements/20261222-partition-spike/` on #348.

### 9.2 B1: the backlog on one node

Built on draft PR #349 (branch `spike/command-backlog`, stacked on #348):
- **Intake:** every report of a partitioned instance goes into `wf_command`, with a shard's inserts
  grouped one transaction at a time.
- **Apply:** one loop per partition reads past its watermark, applies a batch under the row lock,
  and marks its rows done in the same transaction.
- **Answer:** the caller is answered from the done rows.
- **Ownership:** this one node owns every partition, and wake-ups are in memory.

Measured on 16 vCPU Cloud SQL, one server, the 16 vCPU worker VM, 64 partitions, 2026-12-23, on a
fresh environment:

| | off | B1 |
|---|---|---|
| Sustains | just under 1,800 instances/s | 1,800–2,000 (14,400–16,000 steps/s) |
| Probe sojourn at 1,600/s | 3.1 → 3.7 s | 1.3 → 2.0 s |
| Submit p50 | about 90 ms | about 8 ms |
| `lockTask` mean | 5.37 ms | 1.35 ms |
| `wf_token` insert mean | 1.22 ms | 0.33 ms |
| Backlog statements, whole run | — | about 420 s of database time |
| Mean batch | — | 1.5–8 |
| Peak worker VM CPU | 91% | 99% |

What it showed:

- B1 sustains what phase 1's C1 did, about one ladder step over off. Its own statements cost about
  420 s of database time against about 6,000 s of lock waits removed: the second write of the
  command is not what limits it, once its statements avoid the two traps below.
- The worker VM ran out before the database. A rig with more worker CPU is needed to find where
  B1 stops; the project's 32-vCPU quota does not allow one.
- Two runs on an earlier environment measured queue-table bugs, not the design.
  - The done-marking `UPDATE … WHERE id = ? AND status = 0` was served from the partial pending
    index: 1,365 buffers and 3.8 ms a row ([WGL-PART-068](#4-the-command-backlog)).
  - Reads from the lowest `seq` walked dead index entries: 114 ms a read, and B1 held only
    800/s ([WGL-PART-045](#5-the-owner)).
- Signals, cancels and the clock-driven sweeps still wrote partitioned instances on the locked
  path in the measured build. They must go through the owner ([WGL-PART-002](#1-model),
  [WGL-PART-050](#7-sweeps)) before B3 may drop the row lock.

Raw results: `deploy/gcp/measurements/20261223-command-backlog/` on #349.

Since that run, draft PR #350 (branch `spike/owner-commands`, stacked on #349) moves the rest
to the owner:
- **Commands:** `FailTask`, `SignalInstance` and `CancelInstance` are backlog commands. So are the
  portal's cancel and signal, which call the same engine methods.
- **Sweeps:** each partition's loop acts on its own due timers, retries, signal deadlines and
  expired leases between its batches, and the leader sweeps only `part = -1`.
- **Reads:** the due tokens are read once per shard per poll interval, for every partition the
  node owns, through partial indexes on `(part, available_at)` and `(part, lease_expires)`.

Not yet measured.

### 9.3 Variants

| Variant | Behaviour | Isolates |
|---|---|---|
| **B1** | The backlog of [§4](#4-the-command-backlog) on one node that owns every partition: no lease, no fence; `lockInstance` keeps `FOR UPDATE`. | What the table costs, against phase 1's C1. |
| **B2** | B1 with ownership, leases and the fence on 1–3 nodes. | Whether nodes raise throughput, and the cost of notifications between them. |
| **B3** | B2 with `lockInstance` as a plain read under the fence ([WGL-PART-035](#5-the-owner)). | Fewer statements per step. |

### 9.4 Steps

1. **Correctness.** The full test suite and the `conformance` suite with `WIGGLE_PARTITIONS=16` on
   Postgres (testcontainers), plus new tests: a fork whose branches report to different nodes; a
   sub-workflow tree; a reassignment in the middle of a batch, where the old owner is fenced and no
   step is lost or applied twice; a retried request id, pending and done; a receiver killed while it
   waits; a lost notification; an `AMBIGUOUS` batch commit; a mix of legacy and partitioned
   instances.
2. **Statement counts.** `StepStatementsTest` gains B1 and B3, reporting statements **per step** and
   **per batch** at batch sizes 1, 8 and 64, against today's report 5 / start 3 / claim 1. The
   backlog's own statements must not grow with the batch.
3. **Local smoke.** 1–3 nodes, linear and fork/combine workflows, to catch regressions only; the
   serving build is checked on every run.
4. **GCP ceiling.** `ceiling.sh` on 16 vCPU Cloud SQL, on a rig whose worker CPU is not the limit:
   B1 against off on one node, then B2 and B3 with 1, 2 and 3 server nodes. Recorded: steps/s; p99 latency; database CPU;
   lock-wait time (`wait_event_type = 'Lock'`); commits/s; batch and insert-group size
   distributions; the time from insert to answer; notifications/s.
5. **Chaos.** Kill an owner, then a receiver, at 70% of the ceiling; record the pause until the
   owner's partitions run again, and audit for lost or duplicated steps.

### 9.5 Order of work

1. Partitioned ids and the migration (`wf_partition_owner`, `wf_command`, `wf_token.partition`,
   `P` on the home shard).
2. Engine write entry points that take an open `Tx`.
3. The backlog: grouped inserts, the owner's batch on one node, notifications, answers (B1).
4. Request ids on the unary RPCs, then the `Commands` stream and the client's dispatcher.
5. Ownership assignment, leases and the fence (B2).
6. Signals, cancels and sweeps through the owner, and backlog retention (spiked on one node, #350).
7. The variant switch and B3.

## 10. Go / no-go

**Go**, and this chapter moves towards default-on, when all of these hold on 16 vCPU Cloud SQL,
each measured against partitioning off on the same rig:

- at least 1.5× the ceiling, or the database CPU-bound at clearly fewer statements per step;
- p99 latency at moderate load no worse than today's flat ≈260 ms;
- a killed owner's partitions resume within 2× `WIGGLE_PARTITION_LEASE_MILLIS`;
- the conformance suite and the chaos audit pass.

**No-go** when B1 costs more than phase 1's C1 gained *and* B3 does not move the ceiling: the
database's commit throughput is then the ceiling, and the alternatives in
[§12](#12-alternatives-considered) are reconsidered.

## 11. Out of scope

- Databases other than Postgres, for the spike.
- Changing `P` on a live shard.
- Handing a continuation to a waiting worker in memory. An owner knows the next token as soon as it
  mints it, which makes layer 2 of `docs/archive/in-memory-dispatch.md` the natural next step.
- More than one shard, beyond each shard keeping its own partitions, ownership table and backlog.

## 12. Alternatives considered

| Alternative | Removes the lock | Replicated state | Engine change | New infrastructure |
|---|---|---|---|---|
| Kafka as transport only, database unchanged | no | database | none | Kafka |
| Kafka Streams, state in RocksDB, database as a projection | yes | changelog topic | small (`Tx` over a state store) | Kafka |
| Aeron transport, state in local RocksDB | yes | **none** | small | Aeron |
| Aeron Cluster, Raft-replicated state machine | yes | Raft log | **large**: clock, ids and timers must come from the log | Aeron Cluster per partition group |
| Grouping fork-arm reports on the locked path (`SiblingReports`, #265) | partly | database | small | none |
| In-memory mailboxes only, on every node (phase 1) | no: each node is a writer | database | small | none |
| Forwarding each command to its owner over gRPC (this chapter's previous revision) | yes (waits) | database | small to medium | node-to-node calls |
| Clients sending each command straight to its owner | yes (waits) | database | medium | an ownership map in every client |
| Work stealing between owners | no: two writers per instance again | database | medium | none |
| **A command backlog applied by partition owners (this chapter)** | yes (waits) | database, the command written twice | medium | none |

`SiblingReports` (#265, draft, parked) applied same-instance reports that arrived while a leader held
the lock inside the leader's transaction. Locally it cut lock waiters from 8.9 to 0.2; on 16 vCPU
Cloud SQL it moved `lockTask` only from 7.59 to 6.72 ms and left the ceiling where it was, because a
fast lock grant closes the group before the sibling arrives. An owner groups by construction rather
than by timing.

In-memory mailboxes alone (phase 1, [§9.1](#91-phase-1-in-memory-mailboxes-on-one-node)) group only
what one node received. With two nodes, the two arms of one fork can land on different nodes, and
both nodes' batches then take the same instance's row lock, so the waits this chapter removes come
back between nodes.

The previous revision of this chapter sent every command to its owner over gRPC. That needs every
node to know every other node's address, adds a hop between servers to most commands, and makes a
node's failure lose the commands queued in its memory. The backlog gives the single writer without
any of the three: the receiver and the owner meet only in the database, and a queued command survives
either one failing.

Clients sending commands straight to the owner would avoid both the hop and the table, but every
client then has to track ownership and follow it through every reassignment. With the backlog a
client talks to any node.

The previous revision also rejected the backlog because it writes each command a second time, with
its WAL, when `wf_token` inserts are already the second-largest cost at the ceiling. Phase 1 showed
the limit is the round trips of each batch rather than its writes, so the backlog is specified with
its statements grouped per batch ([WGL-PART-061](#4-the-command-backlog),
[WGL-PART-031](#5-the-owner)); B1 measures whether that is enough.

Stealing commands between nodes would let two nodes write one instance at once, which brings back
the lock this chapter removes. A partition moves only when its owner's lease lapses or the live node
set changes ([WGL-PART-020](#3-ownership-and-fencing)).

Partition ownership is spiked first because it needs no new infrastructure and tests directly
whether lock contention is the bottleneck. A log-based design (Kafka Streams, or a Zeebe-style
replicated log) is the next step only if the database's commit throughput turns out to be the
ceiling. Zeebe uses that pattern — single writers per partition, RocksDB, an exported read model —
on its own Raft-replicated log, not on Kafka.

## 13. Withdrawn requirements

*Withdrawn with the move from forwarding to the command backlog.* The ids are kept so they are never
reused ([chapter 00 §2](00-index.md)).

**WGL-PART-036** (withdrawn) A mailbox held at most `WIGGLE_PARTITION_MAILBOX_MAX` commands, and a
forwarding node passed its `RESOURCE_EXHAUSTED` back unchanged. Replaced by
[WGL-PART-065](#4-the-command-backlog).

**WGL-PART-037** (withdrawn) A lost answer was retried without a request table, and partitioning
added no durable record of commands received. Replaced by [WGL-PART-063](#4-the-command-backlog)
and [WGL-PART-066](#4-the-command-backlog).

**WGL-PART-038** (withdrawn) A batch with an unknown commit outcome answered every command as an
unknown commit. Replaced by [WGL-PART-039](#5-the-owner), which resolves the outcome from the
backlog.

**WGL-PART-040** (withdrawn) A node enqueued a command it owned and forwarded any other to the owner
over gRPC. Replaced by [WGL-PART-060](#4-the-command-backlog) and
[WGL-PART-006](#1-model).

**WGL-PART-041** (withdrawn) A forwarded call carried `wiggle-forwarded: <epoch>` and was never
forwarded twice.

**WGL-PART-043** (withdrawn) Each `wf_node` row carried the address other nodes forwarded to.
