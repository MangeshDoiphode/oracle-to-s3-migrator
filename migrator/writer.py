"""Write each slice to its own folder: raw/orders_wide/MIG_SLICE=<i>/

Writing a slice replaces only that slice's folder, so a resumed run can redo one slice
without touching the finished ones. Readers still see one table: Spark rebuilds the
MIG_SLICE column from the folder names.
"""
from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession

from migrator.config import Config
from migrator.partitioner import SLICE_COL


def slice_path(cfg: Config, i: int) -> str:
    return f"{cfg.target.path}/{SLICE_COL}={i}"


def write_slice(df: DataFrame, cfg: Config, i: int) -> str:
    path = slice_path(cfg, i)
    # The slice number lives in the folder name, so it is not stored inside the files.
    (df.drop(SLICE_COL).write.mode("overwrite").option("compression", cfg.target.compression).parquet(path))
    return path


def count_slice(spark: SparkSession, cfg: Config, i: int) -> int:
    """Rows that actually landed in the slice folder (re-read, not trusted from the source)."""
    return spark.read.parquet(slice_path(cfg, i)).count()


def _fs_and_path(spark: SparkSession, path: str):
    jvm = spark.sparkContext._jvm
    p = jvm.org.apache.hadoop.fs.Path(path)
    return p.getFileSystem(spark.sparkContext._jsc.hadoopConfiguration()), p


def target_exists(spark: SparkSession, cfg: Config) -> bool:
    fs, p = _fs_and_path(spark, cfg.target.path)
    return fs.exists(p)


def clear_target(spark: SparkSession, cfg: Config) -> None:
    """Delete everything under the target path (used only when starting a fresh run)."""
    fs, p = _fs_and_path(spark, cfg.target.path)
    if fs.exists(p):
        fs.delete(p, True)
