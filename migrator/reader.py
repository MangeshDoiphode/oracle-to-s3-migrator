"""Read from Oracle with Spark JDBC: the whole table in slices, or one slice on its own."""
from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from migrator.config import Config
from migrator.partitioner import SLICE_COL, build_predicates, source_query


def jdbc_properties(cfg: Config) -> dict[str, str]:
    s = cfg.source
    return {
        "user": s.user,
        "password": s.password,
        "driver": "oracle.jdbc.OracleDriver",
        "fetchsize": str(cfg.partitioning.fetch_size),
    }


def _source(cfg: Config) -> str:
    p = cfg.partitioning
    return source_query(cfg.source.qualified_table, p.strategy, p.num_partitions)


def read_slice(spark: SparkSession, cfg: Config, i: int) -> DataFrame:
    """Rows of one slice only: SELECT ... WHERE MIG_SLICE = i (one JDBC connection)."""
    pred = build_predicates(cfg.partitioning.strategy, cfg.partitioning.num_partitions)[i]
    df = spark.read.jdbc(url=cfg.source.jdbc_url, table=_source(cfg), predicates=[pred],
                         properties=jdbc_properties(cfg))
    return df.withColumn(SLICE_COL, F.col(SLICE_COL).cast("int"))


def read_table(spark: SparkSession, cfg: Config) -> tuple[DataFrame, list[str]]:
    """All slices at once, one task per slice (kept for ad-hoc use)."""
    p = cfg.partitioning
    predicates = build_predicates(p.strategy, p.num_partitions)
    df = spark.read.jdbc(url=cfg.source.jdbc_url, table=_source(cfg), predicates=predicates,
                         properties=jdbc_properties(cfg))
    return df.withColumn(SLICE_COL, F.col(SLICE_COL).cast("int")), predicates
