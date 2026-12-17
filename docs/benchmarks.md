# Benchmarks

Measured on 1 and 7 December 2026 on a MacBook Air with 4 CPU cores. Oracle Free (Docker), Silo as the S3-compatible store (Docker) and Spark 3.5 (`local[4]`) all ran on the same machine. Source table: synthetic `ORDERS_WIDE`, 15 columns, no primary key or index. Target: Parquet (snappy).

| Run | Rows | Strategy | Partitions | Seconds | Rows per second | Notes |
| --- | --- | --- | --- | --- | --- | --- |
| 1 | 1,000,000 | rowid_hash | 8 | 52.5 | 19,056 | First run; may include one-off library download, excluded |
| 2 | 1,000,000 | none | 1 | 48.9 | 20,434 | Baseline |
| 3 | 1,000,000 | rowid_hash | 4 | 44.0 | 22,741 | |
| 4 | 1,000,000 | rowid_hash | 8 | 53.0 | 18,875 | Second run |
| 5 | 1,000,000 | rowid_hash | 16 | 91.9 | 10,882 | |
| 6 | 10,000,000 | none | 1 | 322.4 | 31,015 | Baseline |
| 7 | 10,000,000 | rowid_hash | 4 | 334.4 | 29,900 | |

## Findings

1. **Matching partitions to cores worked best on the smaller table.** At 1 million rows, 4 partitions was 11% faster than one connection.
2. **Over-partitioning hurt.** 8 partitions was 8% slower and 16 partitions 47% slower than one connection. Spark runs only 4 tasks at a time on 4 cores, so extra slices queue, and every slice adds another full scan of the unindexed table.
3. **At 10 million rows, partitioning gave no gain.** 4 partitions was 4% slower than one connection, a gap small enough to be run-to-run variation. Four slices mean four full table scans on a machine where Oracle, Spark and Silo share 4 cores.
4. **Bigger runs showed higher throughput.** One connection went from 20,434 to 31,015 rows/s, because fixed start-up and final re-count costs are spread over more rows.

## Limits

All components share one laptop's CPU and disk, most settings were measured once, and Oracle Free caps the data size. The figures show the pattern, not production speed.

## What it means for real projects

Hash partitioning pays off when the source database has spare capacity and Spark runs on separate machines, such as an Oracle server feeding an EMR cluster. Because each slice still scans the whole table, a candidate improvement is reading ROWID ranges by extent, so each slice reads only its own blocks.

## End-to-end runs (copy, publish to Iceberg, validate)

| Date | Target | Rows | Copy | Publish | Validation | Result |
| --- | --- | --- | --- | --- | --- | --- |
| 13 Dec | Silo (local) | 9,999,995 | 776 s | 497 s | 411 s | PASS, snapshot 1 (`append`) |
| 13 Dec | Silo (local) | 9,999,992 | 537 s | 378 s | 568 s | PASS, snapshot 2 (`overwrite`) |
| 15 Dec | AWS S3, ap-south-1 | 1,000,000 | 50 s | 134 s | 48 s | PASS |

The local timings vary a lot between runs (the first run after a restart is slower because
Oracle's cache is cold), so treat them as orders of magnitude. Publishing is dominated by
rewriting the staged data into the Iceberg table; Iceberg's default hash distribution shuffles
rows before writing, which a `write.distribution-mode=none` table property may avoid
(not yet measured).
