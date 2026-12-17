# oracle-to-s3-migrator

Copy large Oracle tables to an S3 data lake as Apache Iceberg, in parallel, with
slice-by-slice validation, restartable runs and Airflow orchestration — driven by one YAML
file per table.

> All data in this project is synthetic and generated locally. It contains no employer or
> customer data, schemas or code.

## Why

Many enterprises still keep years of core data in Oracle. Moving it to S3 cuts licence cost,
takes analytics off production and makes the data usable for Spark, Athena, Snowflake and ML.
The hard part is doing it safely at scale: tables with **no primary key** cannot be split by
ID, a single-connection copy is slow, a failure late in a long run should not mean starting
again, and nobody should have to *trust* that the copy is complete.

## What it does

- **Splits a keyless table** into N slices with `ORA_HASH(ROWID)` and copies them in parallel,
  one JDBC connection per slice.
- **Proves the copy is correct**: 32 checks per slice (row counts, non-null counts, sums,
  text lengths, min/max timestamps) computed in Oracle and on the target, then compared.
- **Resumes after failures**: every slice is its own job with its status saved; a re-run
  copies only the unfinished slices.
- **Publishes atomically to Iceberg**: slices land in a staging area and are published in one
  commit, so readers never see a half-loaded table; every load is a snapshot (time travel).
- **Runs under Airflow**: pre-flight checks, migrate (auto-retried, and each retry resumes),
  validate, summary.
- **Same code locally and on AWS**: Silo (S3-compatible) in Docker, or real S3 with a
  least-privilege IAM user.

## Architecture

```mermaid
flowchart LR
    A["Airflow DAG<br/>check_source, migrate, validate, summary"]
    O[("Oracle<br/>no PK, no index")]
    P["Partitioner<br/>ORA_HASH(ROWID) to MIG_SLICE"]
    J["Slice jobs<br/>parallel, restartable"]
    ST[("State file<br/>status per slice")]
    R["S3 raw/ staging<br/>one folder per slice"]
    PB["Publisher<br/>one atomic commit"]
    I[("Iceberg table<br/>snapshots, time travel")]
    V["Validator<br/>32 checks per slice"]
    REP["Report<br/>PASS or FAIL per slice"]

    O --> P --> J --> R --> PB --> I
    J <--> ST
    O -- "checks in Oracle" --> V
    I -- "same checks on S3" --> V
    V --> REP
    A -.-> P
```

The same diagram as an image: [`docs/images/architecture.png`](docs/images/architecture.png).

## Results (measured)

All local runs: MacBook Air, 4 CPU cores, 8 GB RAM, with Oracle Free, Silo and Spark
(`local[4]`) on the same machine. Full table: [`docs/benchmarks.md`](docs/benchmarks.md).

**Parallel reads**

| Table | One connection | 4 slices | 8 slices | 16 slices |
| --- | --- | --- | --- | --- |
| 1M rows | 20,434 rows/s | 22,741 rows/s (+11%) | 18,875 rows/s (−8%) | 10,882 rows/s (−47%) |
| 10M rows | 31,015 rows/s | 29,900 – 32,769 rows/s | — | — |

Matching slices to cores helped; over-partitioning hurt, because each slice re-scans the
unindexed table and extra slices queue for the 4 cores. At 10M rows the gain disappeared on a
single shared machine (run-to-run variation was about 9%). The approach pays off when the
source has spare capacity and Spark runs on separate machines (e.g. Oracle feeding EMR).

**Validation catches real damage** (10M-row table, changes made in Oracle after copying)

| Change | Caught by | Where |
| --- | --- | --- |
| 5 rows deleted | `MIG_ROW_COUNT` and every sum | Slices 1, 2, 3; slice 0 still PASS |
| 3 amounts changed by one cent | `TOTAL_AMOUNT__SUM` (off by 0.01 and 0.02) | Slices 2 and 3 |
| 2 notes cut from 60 to 10 characters | `NOTES__SUM_LENGTH` (off by exactly 100) | Slice 0 |

**Restart and orchestration**

- A run stopped after 2 of 4 slices; the re-run copied only the other 2 (346 s) and
  validation passed on all 4.
- Under Airflow, the stopped `migrate` task was retried automatically and the retry resumed
  with `slices done [0, 1], to do [2, 3]`.

**Iceberg**

- Two publishes gave two snapshots (`append` with 9,999,995 rows, then `overwrite` with
  9,999,992 after 3 source deletes). Time travel to the first snapshot still returned 9,999,995.

**Real AWS S3** (ap-south-1, 1M rows over a home connection)

| Copy | Publish to Iceberg | Validation |
| --- | --- | --- |
| 50 s | 134 s | 48 s — PASS on all 4 slices |

![Bucket in the AWS console](docs/images/aws-s3-bucket.png)

**A bug worth mentioning:** the first 10M-row run with per-slice folders failed with
`OutOfMemoryError`. Spark was sorting each task's 2.5M rows by partition before writing, even
though each task held a single slice, and local mode was capped at the 1 GB default driver
heap (`executor_memory` has no effect locally). Disabling the planned-write sort and setting
`driver_memory` fixed it.

## Quick start (local)

Needs Docker Desktop (about 4 GB memory), Java 17 and Python 3.11 or 3.12.

```bash
cp .env.example .env                       # then replace every <...> with your own values
set -a && . ./.env && set +a
docker compose up -d                       # Oracle Free + Silo, wait for Oracle "healthy"
python3.12 -m venv .venv && . .venv/bin/activate && pip install -r requirements.txt
python -m pytest -q

python -m generator.generate --rows 1000000 --batch 200000 --recreate
python -m migrator.preflight     --config configs/orders_wide.yaml
python -m migrator.run           --config configs/orders_wide.yaml   # copy, publish, validate
python -m migrator.inspect_table --config configs/orders_wide.yaml   # snapshots, time travel
```

Other commands: `--status` (saved progress), `--fresh` (ignore progress), `--dry-run`
(show slice queries), `--simulate-failure-after N` (test resuming),
`python -m migrator.validate` (validation only).

**Airflow**

```bash
bash scripts/install_airflow.sh            # once: Airflow 2.10.5 in its own .venv-airflow
source scripts/airflow_env.sh              # every new Terminal
airflow standalone                         # UI on http://localhost:8080
```

**Real AWS S3**: create a private bucket and an IAM user with
[`scripts/aws_iam_policy.json`](scripts/aws_iam_policy.json) (one bucket only), add the keys
to `.env`, set the bucket in [`configs/orders_aws.yaml`](configs/orders_aws.yaml), then run the
same commands with that config.

## How it works

**Slicing.** `ORA_HASH(ROWID, N-1)` gives every row a slice number 0..N-1, added to the source
query as a column, `MIG_SLICE`. Spark reads each slice with `WHERE MIG_SLICE = i`. The slice
number is kept with the data, so every later step can work slice by slice.

**Validation.** For each slice the same aggregates are computed in Oracle (one grouped query,
one table scan) and on the target. Rows are not hashed, because Oracle and Spark hash
differently; counts, sums and lengths mean the same in both, so they compare exactly. The
result is a JSON report and exit code 1 on any mismatch.

**Restartability.** Each slice is a separate Spark job writing its own folder and recorded in
`state/<table>.json` (PENDING, RUNNING, DONE, FAILED, with rows, time and attempts). A slice
is DONE only after its files are written and re-counted. Re-runs skip DONE slices; re-copying a
slice replaces its folder, so nothing is duplicated.

**Iceberg.** When all slices are DONE, the staged folders are published to
`lake.migration.<table>` in one commit. A failed publish is retried without re-copying.
Validation checks the published table, which is what consumers read.

**Airflow.** `check_source >> migrate >> validate >> summary`. `migrate` has 2 retries;
`summary` runs even after a failure; `max_active_runs=1` because runs share a state file.

## Design decisions and trade-offs

| Decision | Why | Trade-off |
| --- | --- | --- |
| Hash of `ROWID` for slicing | Works on tables with no key or index | Each slice scans the whole table |
| Aggregate checks, not row hashes | Comparable across Oracle and Spark | Two errors that exactly cancel in a sum would slip past (very unlikely alongside counts and lengths) |
| Stage, then publish to Iceberg | Restartable copy plus atomic visibility | Data is written twice |
| JSON state file | Simple, inspectable, enough for one writer | Production would use a database table or DynamoDB |
| Hadoop catalog for Iceberg | No extra services locally | On AWS, use the Glue catalog for Athena and EMR |
| Secrets only in environment variables | Nothing sensitive in YAML or Git | `.env` must be loaded in each shell |

## Known limits

- Source load is roughly N full scans for N slices.
- Oracle Free limits database size, so local tests stop at tens of millions of rows.
- Each publish rewrites the whole table; incremental loads would use Iceberg `MERGE` or CDC.
- Validation recomputes slices from the config, so use the same `strategy` and
  `num_partitions` as the copy.

## Next steps

- Glue catalog on AWS, queried from Athena.
- ROWID ranges by extent, so each slice reads only its own blocks.
- Incremental loads with change data capture.

## Project layout

| Path | Purpose |
| --- | --- |
| `configs/` | One YAML per table: `orders_wide.yaml` (local), `orders_aws.yaml` (AWS) |
| `generator/` | Creates an unindexed Oracle table with synthetic rows |
| `migrator/partitioner.py` | `MIG_SLICE` column and per-slice filters |
| `migrator/reader.py`, `writer.py` | JDBC read and Parquet write per slice |
| `migrator/state.py`, `orchestrator.py` | Saved progress and parallel, resumable slice jobs |
| `migrator/publisher.py`, `inspect_table.py` | Iceberg publish, snapshots and time travel |
| `migrator/reconcile.py`, `validator.py` | Validation checks and comparison |
| `migrator/preflight.py`, `summary.py` | First and last Airflow tasks |
| `migrator/run.py`, `validate.py` | Command-line entry points |
| `dags/` | Airflow DAG |
| `scripts/` | Airflow setup and the IAM policy for AWS |
| `docs/` | Benchmarks and images |
| `tests/` | 76 tests, including local Spark and a real Airflow DAG load |

## License

MIT — see [LICENSE](LICENSE).
