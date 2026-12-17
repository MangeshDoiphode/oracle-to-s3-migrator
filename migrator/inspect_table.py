"""Look inside the Iceberg table: row count, snapshot history and time travel.

    python -m migrator.inspect_table --config configs/orders_wide.yaml
    python -m migrator.inspect_table --config configs/orders_wide.yaml --snapshot 1234567890
"""
from __future__ import annotations

import argparse

from migrator import config as config_mod


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description="Show an Iceberg table's snapshots and time travel")
    ap.add_argument("--config", required=True)
    ap.add_argument("--snapshot", type=int, help="count rows as of this snapshot id (time travel)")
    args = ap.parse_args(argv)
    cfg = config_mod.load(args.config)
    if not cfg.target.iceberg:
        print("This config writes plain Parquet (format: parquet); there is no Iceberg table.")
        return 1

    from migrator import spark_session

    spark = spark_session.build(cfg, app_name="oracle-to-s3-inspect")
    spark.sparkContext.setLogLevel("WARN")
    t = cfg.target.iceberg.full_name
    try:
        print(f"\nTable {t}: {spark.table(t).count():,} rows now\n")
        print("Snapshots (every publish is one; older ones stay readable until expired):")
        spark.sql(f"""
            SELECT snapshot_id, committed_at, operation,
                   summary['added-records']   AS added_rows,
                   summary['deleted-records'] AS removed_rows,
                   summary['total-records']   AS total_rows
            FROM {t}.snapshots ORDER BY committed_at""").show(truncate=False)
        print("Rows per slice (each slice is one partition):")
        spark.sql(f"SELECT partition.MIG_SLICE AS slice, record_count AS rows, file_count AS files "
                  f"FROM {t}.partitions ORDER BY slice").show()
        if args.snapshot:
            n = spark.sql(f"SELECT COUNT(*) FROM {t} VERSION AS OF {args.snapshot}").first()[0]
            print(f"Time travel: as of snapshot {args.snapshot} the table had {n:,} rows\n")
        return 0
    finally:
        spark.stop()


if __name__ == "__main__":
    raise SystemExit(main())
