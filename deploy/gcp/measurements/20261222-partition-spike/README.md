# Partition ownership spike, phase 1: GCP ceiling A/B (2026-12-22)

The off / C0 / C1 runs behind [spec chapter 87 §8.5](../../../../docs/spec/87-partition-ownership.md#85-phase-1-results),
at revision `f2658901` (PR #348), made with `deploy/gcp/ceiling.sh`.

| Folder | Worker VM | Server env |
|---|---|---|
| `1-worker8-off` | `c3-standard-8`, 4 workers | none |
| `1-worker8-c0` | `c3-standard-8`, 4 workers | `WIGGLE_PARTITIONS=64 WIGGLE_PARTITION_VARIANT=c0` |
| `1-worker8-c1` | `c3-standard-8`, 4 workers | `WIGGLE_PARTITIONS=64 WIGGLE_PARTITION_VARIANT=c1` |
| `2-worker16-off` | `c2d-standard-16`, 8 workers | none |
| `2-worker16-c0` | `c2d-standard-16`, 8 workers | `WIGGLE_PARTITIONS=64 WIGGLE_PARTITION_VARIANT=c0` |
| `2-worker16-c1` | `c2d-standard-16`, 8 workers | `WIGGLE_PARTITIONS=64 WIGGLE_PARTITION_VARIANT=c1` |

Each folder holds:

- `params.env`: the environment and knobs as `ceiling.sh run` recorded them;
- `bench.log`: `RateCeilingBench`'s ladder, probes and confirm;
- `pg_stat_statements.txt`: the 25 statements with the most execution time over the run;
- `mailboxes.log`: the server's mailbox counters, every 10 s (partitioned runs only).

Not kept, for size (90–150 MB a run): `server.jfr`, the server and worker journals, and the mpstat
samples. CPU figures in §8.5 come from those mpstat samples and, for the database, from the Cloud
Monitoring metric `cloudsql.googleapis.com/database/cpu/utilization`.
