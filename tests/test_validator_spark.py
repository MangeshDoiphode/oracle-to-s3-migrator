"""Spark half of validation, run on a small local table (no Oracle, no S3 needed).

Skipped automatically if PySpark or Java is not available.
"""
import shutil
from datetime import datetime
from decimal import Decimal

import pytest

pyspark = pytest.importorskip("pyspark")
if shutil.which("java") is None:
    pytest.skip("Java not installed", allow_module_level=True)

from pyspark.sql import SparkSession, types as T  # noqa: E402

from migrator import reconcile, validator  # noqa: E402
from migrator.partitioner import SLICE_COL  # noqa: E402

SCHEMA = T.StructType([
    T.StructField("ORDER_ID", T.DecimalType(18, 0)),
    T.StructField("TOTAL_AMOUNT", T.DecimalType(14, 2)),
    T.StructField("NOTES", T.StringType()),
    T.StructField("ORDER_TS", T.TimestampType()),
    T.StructField(SLICE_COL, T.IntegerType()),
])
ROWS = [
    (Decimal(1), Decimal("10.50"), "abc", datetime(2026, 1, 1, 9), 0),
    (Decimal(2), Decimal("20.25"), None, datetime(2026, 1, 3, 9), 0),
    (Decimal(3), Decimal("5.00"), "hello", datetime(2025, 6, 1, 9), 1),
]


@pytest.fixture(scope="module")
def spark():
    s = SparkSession.builder.master("local[2]").appName("test").getOrCreate()
    s.sparkContext.setLogLevel("ERROR")
    yield s
    s.stop()


def test_kinds_and_checks_per_slice(spark, tmp_path):
    path = str(tmp_path / "out")
    spark.createDataFrame(ROWS, SCHEMA).write.partitionBy(SLICE_COL).parquet(path)
    assert (tmp_path / "out" / "MIG_SLICE=0").is_dir()

    df = spark.read.parquet(path)
    kinds = validator.column_kinds(df.schema)
    assert kinds == [("ORDER_ID", "numeric"), ("TOTAL_AMOUNT", "numeric"),
                     ("NOTES", "string"), ("ORDER_TS", "temporal")]

    plan = reconcile.metric_plan(kinds)
    got = validator.target_checks(spark, path, plan)
    assert set(got) == {0, 1}
    s0 = got[0]
    assert s0[reconcile.ROW_COUNT] == 2
    assert s0["TOTAL_AMOUNT__SUM"] == Decimal("30.75")
    assert s0["NOTES__COUNT"] == 1            # one NULL
    assert s0["NOTES__SUM_LENGTH"] == 3
    assert s0["ORDER_TS__MIN"] == datetime(2026, 1, 1, 9)
    assert s0["ORDER_TS__MAX"] == datetime(2026, 1, 3, 9)

    # The same numbers as Oracle would send them (NUMBER -> Decimal with 10 places) pass...
    oracle_like = {sl: {k: (Decimal(str(v)).quantize(Decimal("1.0000000000"))
                            if isinstance(v, (int, Decimal)) else v) for k, v in row.items()}
                   for sl, row in got.items()}
    assert reconcile.compare(oracle_like, got, plan)["status"] == "PASS"
    # ...and one cent of difference in slice 1 fails only slice 1.
    oracle_like[1]["TOTAL_AMOUNT__SUM"] = Decimal("5.01")
    r = reconcile.compare(oracle_like, got, plan)
    assert r["slices_failed"] == [1]


def test_slice_folders_rewrite_one_slice_and_read_as_one_table(spark, tmp_path):
    """The restartable layout: one folder per slice, each written on its own."""
    from types import SimpleNamespace

    from migrator import writer

    cfg = SimpleNamespace(target=SimpleNamespace(path=str(tmp_path / "t"), compression="snappy"))
    df = spark.createDataFrame(ROWS, SCHEMA)
    for i in (0, 1):
        writer.write_slice(df.filter(f"{SLICE_COL} = {i}"), cfg, i)
    assert writer.count_slice(spark, cfg, 0) == 2 and writer.count_slice(spark, cfg, 1) == 1

    # Re-running slice 1 replaces only slice 1: no duplicates, slice 0 untouched.
    writer.write_slice(df.filter(f"{SLICE_COL} = 1"), cfg, 1)
    whole = spark.read.parquet(cfg.target.path)
    assert whole.count() == 3
    assert sorted(r[SLICE_COL] for r in whole.select(SLICE_COL).distinct().collect()) == [0, 1]
    assert dict(whole.dtypes)[SLICE_COL] == "int"

    # And the validator's checks read the same layout.
    plan = reconcile.metric_plan(validator.column_kinds(whole.schema))
    assert validator.target_checks(spark, cfg.target.path, plan)[1][reconcile.ROW_COUNT] == 1

    assert writer.target_exists(spark, cfg)
    writer.clear_target(spark, cfg)
    assert not writer.target_exists(spark, cfg)
