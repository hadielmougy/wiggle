# Partition spike B1: GCP ceiling A/B (2026-12-23)

`off` against `WIGGLE_PARTITIONS=64 WIGGLE_PARTITION_VARIANT=b1` (PR #349), made with
`deploy/gcp/ceiling.sh` on 16 vCPU Cloud SQL (`db-custom-16-65536`), one `c3-standard-8` server
node, a `c2d-standard-16` worker VM running 8 workers × 256 slots, and a `c3-standard-8` load VM.

| Folder | Revision | Environment | What it measured |
|---|---|---|---|
| `1-off` | `711b09a5` | first | today's locked path |
| `1-b1-wrong-index` | `711b09a5` | first | B1 with the done-marking `UPDATE … WHERE id=? AND status=0`, which PostgreSQL served from the partial pending index (1,365 buffers, 3.8 ms a row) |
| `1-b1-dead-entries` | `0dbc2c49` | first | B1 with that fixed, reading pending rows from the lowest `seq` through the pending index's dead entries (114 ms a read) |
| `2-off` | `22f2c596` | second, fresh | today's locked path |
| `2-b1` | `22f2c596` | second, fresh | B1 with a per-partition `seq` watermark and count-based autovacuum on `wf_command` |

Compare runs only within one environment. The first environment was deleted under the runs before
the fixed build could be measured on it; the second was brought up fresh for `2-off` and `2-b1`.

## Result (second environment)

| | `2-off` | `2-b1` |
|---|---|---|
| Ladder | passes 1800, fails 2000 | passes 2000, fails 2400 |
| 60 s confirm | 1800/s unstable | 2000/s unstable |
| Sustains | just under 1800/s | 1800–2000/s (14,400–16,000 steps/s) |
| Probe sojourn at 1600/s | 3.1 → 3.7 s | 1.3 → 2.0 s |
| Submit p50 at 1600/s | 89 ms | 8 ms |
| `lockTask` mean | 5.37 ms | 1.35 ms |
| `wf_token` INSERT mean | 1.22 ms | 0.33 ms |
| Backlog statements, total | — | ≈ 420 s |
| Mean batch | — | 1.5–8 |
| Peak CPU, server / worker VM | 74% / 91% | 79% / 99% |

B1 matches phase 1's C1: about one ladder step over `off`. Its own statements cost little next to
the lock waits they remove, and the worker VM, not the database, ran out first.

Each folder holds `params.env`, `bench.log` and `pg_stat_statements.txt` (the 25 statements with
the most execution time over the run); the B1 folders also hold `backlog.log`, the server's backlog
counters every 10 s within the run. Not kept, for size: `server.jfr`, the journals and the mpstat
samples, which the CPU figures come from.
