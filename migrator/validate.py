"""Validation only: reconcile what is already in S3 against Oracle, without copying.

    python -m migrator.validate --config configs/orders_wide.yaml

Use the same config (same strategy and num_partitions) as the migration you are checking,
because the slices are recomputed from it. Exit code 0 = PASS, 1 = FAIL.
"""
from __future__ import annotations

import argparse
import logging

from migrator import config as config_mod


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description="Reconcile S3 output against the Oracle source")
    ap.add_argument("--config", required=True)
    args = ap.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    cfg = config_mod.load(args.config)

    from migrator import spark_session, validator

    spark = spark_session.build(cfg, app_name="oracle-to-s3-validate")
    spark.sparkContext.setLogLevel("WARN")
    try:
        return 0 if validator.validate(spark, cfg)["status"] == "PASS" else 1
    finally:
        spark.stop()


if __name__ == "__main__":
    raise SystemExit(main())
