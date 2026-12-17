"""Publish the staged slices to an Iceberg table in one atomic commit.

Why stage first and publish second?
  * The slices land as plain Parquet folders (restartable, one folder per slice).
  * Only when every slice is DONE are they published to the Iceberg table, in ONE commit.
  * Readers of the table therefore never see a half-loaded table: before the commit they see
    the previous version, after it the new one. Each publish is an Iceberg *snapshot*, so
    earlier loads stay queryable (time travel) until they are expired.
"""
from __future__ import annotations

import logging

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from migrator.config import Config
from migrator.partitioner import SLICE_COL

log = logging.getLogger("migrator")


def table_exists(spark: SparkSession, cfg: Config) -> bool:
    ic = cfg.target.iceberg
    return spark.sql(f"SHOW TABLES IN {ic.catalog}.{ic.namespace}").filter(
        F.col("tableName") == ic.table).count() > 0


def publish(spark: SparkSession, cfg: Config) -> int:
    """Load all staged slices into the Iceberg table; return the new snapshot id."""
    ic = cfg.target.iceberg
    staged = spark.read.parquet(cfg.target.path)  # MIG_SLICE comes back from the folder names
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {ic.catalog}.{ic.namespace}")
    if table_exists(spark, cfg):
        # Replace the table's contents with this load, as one new snapshot.
        staged.writeTo(ic.full_name).overwrite(F.lit(True))
    else:
        staged.writeTo(ic.full_name).partitionedBy(F.col(SLICE_COL)).create()
    snap = current_snapshot(spark, cfg)
    log.info("Published %s to Iceberg table %s as snapshot %s",
             cfg.target.path, ic.full_name, snap)
    return snap


def current_snapshot(spark: SparkSession, cfg: Config) -> int:
    ic = cfg.target.iceberg
    row = spark.sql(f"SELECT snapshot_id FROM {ic.full_name}.snapshots "
                    "ORDER BY committed_at DESC LIMIT 1").first()
    return int(row[0])
