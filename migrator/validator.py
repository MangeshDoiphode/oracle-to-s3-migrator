"""Run the reconciliation: checks in Oracle, the same checks on the Parquet, compare, report."""
from __future__ import annotations

import json
import logging
import time
from datetime import datetime
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T

from migrator import reconcile
from migrator.config import Config
from migrator.partitioner import SLICE_COL, source_query
from migrator.reader import jdbc_properties

log = logging.getLogger("migrator.validate")


def column_kinds(schema: T.StructType) -> list[tuple[str, str]]:
    """Map each Spark column type to the kind of checks it gets."""
    out = []
    for f in schema.fields:
        if f.name.upper() == SLICE_COL:
            continue
        dt = f.dataType
        if isinstance(dt, (T.DecimalType, T.IntegerType, T.LongType, T.ShortType, T.ByteType)):
            kind = "numeric"
        elif isinstance(dt, (T.FloatType, T.DoubleType)):
            kind = "float"
        elif isinstance(dt, T.StringType):
            kind = "string"
        elif isinstance(dt, (T.TimestampType, T.DateType)) or type(dt).__name__ == "TimestampNTZType":
            kind = "temporal"
        else:
            kind = "other"  # e.g. binary: only the non-null count is checked
        out.append((f.name, kind))
    return out


def _spark_expr(m: reconcile.Metric):
    c = F.col(m.column) if m.column else None
    return {
        "count_rows": lambda: F.count(F.lit(1)),
        "count": lambda: F.count(c),
        "sum": lambda: F.sum(c),
        "sum_length": lambda: F.sum(F.length(c)),
        "min": lambda: F.min(c),
        "max": lambda: F.max(c),
    }[m.agg]().alias(m.name)


def _rows_by_slice(rows) -> dict[int, dict]:
    out = {}
    for r in rows:
        d = r.asDict()
        out[int(d.pop(SLICE_COL))] = d
    return out


def target_df(spark: SparkSession, cfg: Config):
    """What consumers read: the Iceberg table when publishing to Iceberg, else the Parquet folders."""
    if cfg.target.iceberg:
        return spark.table(cfg.target.iceberg.full_name)
    return spark.read.parquet(cfg.target.path)


def target_name(cfg: Config) -> str:
    return cfg.target.iceberg.full_name if cfg.target.iceberg else cfg.target.path


def target_checks(spark: SparkSession, path_or_df, plan: list[reconcile.Metric]) -> dict[int, dict]:
    df = spark.read.parquet(path_or_df) if isinstance(path_or_df, str) else path_or_df
    return _rows_by_slice(df.groupBy(SLICE_COL).agg(*[_spark_expr(m) for m in plan]).collect())


def source_checks(spark: SparkSession, cfg: Config, plan: list[reconcile.Metric]) -> dict[int, dict]:
    p = cfg.partitioning
    query = reconcile.oracle_aggregate_query(
        source_query(cfg.source.qualified_table, p.strategy, p.num_partitions), plan)
    df = spark.read.jdbc(url=cfg.source.jdbc_url, table=query, properties=jdbc_properties(cfg))
    return _rows_by_slice(df.collect())


def save_report(report: dict, cfg: Config) -> Path:
    folder = Path(cfg.validation.report_dir)
    folder.mkdir(parents=True, exist_ok=True)
    path = folder / f"{cfg.source.table.lower()}_{datetime.now():%Y%m%dT%H%M%S}.json"
    path.write_text(json.dumps(report, indent=2, default=str), encoding="utf-8")
    return path


def validate(spark: SparkSession, cfg: Config) -> dict:
    started = time.time()
    target = target_df(spark, cfg)
    name = target_name(cfg)
    # The checks are built from the target's columns, so a column missing on either side
    # shows up as a failed check instead of silently being skipped.
    plan = reconcile.metric_plan(column_kinds(target.schema))
    log.info("Validating %s against %s: %d checks per slice", cfg.source.qualified_table, name, len(plan))
    report = reconcile.compare(source_checks(spark, cfg, plan), target_checks(spark, target, plan),
                               plan, cfg.validation.float_tolerance)
    report.update({
        "table": cfg.source.qualified_table,
        "target": name,
        "strategy": cfg.partitioning.strategy,
        "validated_at": datetime.now().isoformat(timespec="seconds"),
        "seconds": round(time.time() - started, 1),
    })
    print(reconcile.format_report(report))
    log.info("Report saved to %s", save_report(report, cfg))
    return report
