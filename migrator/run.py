"""Copy one Oracle table to S3 slice by slice, resume after failures, then reconcile.

    python -m migrator.run --config configs/orders_wide.yaml            # copy (or resume) + validate
    python -m migrator.run --config configs/orders_wide.yaml --status   # show progress of the last run
    python -m migrator.run --config configs/orders_wide.yaml --fresh    # ignore progress, copy everything
    python -m migrator.run --config configs/orders_wide.yaml --dry-run  # show the slice queries
    python -m migrator.run --config configs/orders_wide.yaml --simulate-failure-after 2

How resuming works: every slice is its own Spark job writing its own folder, and its status
is saved in state/<table>.json. If a run stops part-way, running the same command again copies
only the slices that are not DONE. When the last run finished completely, a new run starts fresh.

With `format: iceberg`, the slice folders are a staging area: once every slice is DONE they are
published to the Iceberg table in one atomic commit (a new snapshot), and validation checks the
table. A failed publish is retried by running the same command again, without re-copying.

Exit codes: 0 success, 1 validation failed, 2 some slices failed, 3 simulated failure, 130 Ctrl+C.
"""
from __future__ import annotations

import argparse
import logging
import time
from pathlib import Path

from migrator import config as config_mod
from migrator.partitioner import build_predicates, slice_count, source_query
from migrator.state import RunState

log = logging.getLogger("migrator")


def signature(cfg) -> dict:
    """What must match for a previous run to be resumed."""
    p = cfg.partitioning
    return {"table": cfg.source.qualified_table, "target": cfg.target.path,
            "strategy": p.strategy, "num_partitions": slice_count(p.strategy, p.num_partitions),
            "format": cfg.target.format}


def is_complete(state, cfg) -> bool:
    """A run is complete when every slice is copied and, for Iceberg, the table was published."""
    return state.all_done() and (cfg.target.iceberg is None or bool(state.published))


def state_path(cfg) -> Path:
    return Path(cfg.execution.state_dir) / f"{cfg.source.table.lower()}.json"


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description="Copy one Oracle table to S3 as Parquet")
    ap.add_argument("--config", required=True, help="path to a table YAML config")
    ap.add_argument("--dry-run", action="store_true", help="print the slice queries and exit")
    ap.add_argument("--status", action="store_true", help="show the saved progress and exit")
    ap.add_argument("--fresh", action="store_true", help="ignore saved progress and copy everything")
    ap.add_argument("--skip-validation", action="store_true", help="copy only, no reconciliation")
    ap.add_argument("--simulate-failure-after", type=int, metavar="N",
                    help="testing: stop the run once N slices have finished")
    args = ap.parse_args(argv)

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    cfg = config_mod.load(args.config)
    p = cfg.partitioning

    if args.dry_run:
        table = source_query(cfg.source.qualified_table, p.strategy, p.num_partitions)
        for i, pred in enumerate(build_predicates(p.strategy, p.num_partitions)):
            print(f"slice {i}: SELECT * FROM {table} WHERE {pred}")
        return 0

    previous = RunState.load(state_path(cfg))
    if args.status:
        print(previous.summary() if previous else "No saved run yet.")
        return 0

    # Imported here so --dry-run and --status work on a machine without Spark installed.
    from migrator import orchestrator, publisher, reader, spark_session, validator, writer

    spark = spark_session.build(cfg)
    spark.sparkContext.setLogLevel("WARN")
    try:
        sig = signature(cfg)
        if previous and not args.fresh and not is_complete(previous, cfg) and previous.signature == sig:
            state = previous
            log.info("Resuming run %s: slices done %s, to do %s",
                     state.run_id, state.slices_with("DONE"), state.to_do())
        else:
            if previous and not is_complete(previous, cfg) and previous.signature != sig:
                log.warning("Unfinished run %s used different settings; starting fresh", previous.run_id)
            if cfg.target.mode == "errorifexists" and writer.target_exists(spark, cfg):
                log.error("Target %s already exists and mode is errorifexists", cfg.target.path)
                return 2
            writer.clear_target(spark, cfg)
            state = RunState.new(state_path(cfg), sig, sig["num_partitions"])
            log.info("Fresh run %s: %d slices", state.run_id, sig["num_partitions"])

        def copy_slice(i: int) -> int:
            writer.write_slice(reader.read_slice(spark, cfg, i), cfg, i)
            return writer.count_slice(spark, cfg, i)

        started = time.time()
        to_do = state.to_do()
        try:
            outcome = orchestrator.run_slices(
                state, to_do, copy_slice, cfg.execution.max_parallel_slices,
                on_abort=spark.sparkContext.cancelAllJobs, fail_after=args.simulate_failure_after)
        except orchestrator.SimulatedFailure as exc:
            log.error("%s. Run the same command again to resume.", exc)
            print(state.summary())
            return 3
        except KeyboardInterrupt:
            log.error("Interrupted. Run the same command again to resume.")
            print(state.summary())
            return 130

        if outcome.failed:
            print(state.summary())
            log.error("Slices %s failed. Run the same command again to retry only those.", outcome.failed)
            return 2

        elapsed = time.time() - started
        rows = state.total_rows()
        log.info("Copied %d slices in this run (%.1fs). %s now holds %s rows",
                 len(to_do), elapsed, cfg.target.path, f"{rows:,}")

        if cfg.target.iceberg and not state.published:
            t0 = time.time()
            state.mark_published(publisher.publish(spark, cfg))
            log.info("Publish took %.1fs", time.time() - t0)
        print(state.summary())

        if args.skip_validation or not cfg.validation.enabled:
            log.info("Validation skipped")
            return 0
        report = validator.validate(spark, cfg)
        return 0 if report["status"] == "PASS" else 1
    finally:
        spark.stop()


if __name__ == "__main__":
    raise SystemExit(main())
