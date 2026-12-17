"""Create a wide, UNINDEXED Oracle table full of synthetic rows.

Rows are generated inside Oracle with SQL (CONNECT BY LEVEL + DBMS_RANDOM), which is
orders of magnitude faster than sending rows from Python. The table has no primary key
and no index on purpose: that is the situation where ROWID hash partitioning is needed.

All data is random and invented. Nothing here comes from any employer or real customer.

Usage: python -m generator.generate --rows 10000000 --batch 200000 --recreate
"""
from __future__ import annotations

import argparse
import os
import re
import time

TABLE = "ORDERS_WIDE"
_IDENT = re.compile(r"^[A-Za-z][A-Za-z0-9_$#]*$")

DDL = """
CREATE TABLE {table} (
    order_id        NUMBER(18)     NOT NULL,
    customer_id     NUMBER(12)     NOT NULL,
    order_ts        TIMESTAMP      NOT NULL,
    status          VARCHAR2(12)   NOT NULL,
    channel         VARCHAR2(12)   NOT NULL,
    country         VARCHAR2(2)    NOT NULL,
    currency        VARCHAR2(3)    NOT NULL,
    quantity        NUMBER(6)      NOT NULL,
    unit_price      NUMBER(10,2)   NOT NULL,
    discount_pct    NUMBER(5,2),
    tax_amount      NUMBER(12,2),
    total_amount    NUMBER(14,2)   NOT NULL,
    shipping_city   VARCHAR2(40),
    coupon_code     VARCHAR2(12),
    notes           VARCHAR2(200)
)
"""

# One batch of rows. :first_id is the first order_id of the batch, :batch_rows the batch size.
# (Bind names must not be Oracle reserved words: :start fails with ORA-01745.)
INSERT_BATCH = """
INSERT /*+ APPEND */ INTO {table}
SELECT
    :first_id + LEVEL - 1                                                     AS order_id,
    TRUNC(DBMS_RANDOM.VALUE(1, 5000000))                                      AS customer_id,
    SYSTIMESTAMP - NUMTODSINTERVAL(DBMS_RANDOM.VALUE(0, 730 * 86400), 'SECOND') AS order_ts,
    CASE MOD(LEVEL, 5) WHEN 0 THEN 'NEW' WHEN 1 THEN 'PAID' WHEN 2 THEN 'SHIPPED'
                       WHEN 3 THEN 'DELIVERED' ELSE 'CANCELLED' END           AS status,
    CASE MOD(LEVEL, 3) WHEN 0 THEN 'WEB' WHEN 1 THEN 'MOBILE' ELSE 'STORE' END AS channel,
    CASE MOD(LEVEL, 4) WHEN 0 THEN 'IN' WHEN 1 THEN 'GB' WHEN 2 THEN 'US' ELSE 'DE' END AS country,
    CASE MOD(LEVEL, 4) WHEN 0 THEN 'INR' WHEN 1 THEN 'GBP' WHEN 2 THEN 'USD' ELSE 'EUR' END AS currency,
    TRUNC(DBMS_RANDOM.VALUE(1, 20))                                           AS quantity,
    ROUND(DBMS_RANDOM.VALUE(1, 500), 2)                                       AS unit_price,
    CASE WHEN MOD(LEVEL, 7) = 0 THEN NULL ELSE ROUND(DBMS_RANDOM.VALUE(0, 30), 2) END AS discount_pct,
    ROUND(DBMS_RANDOM.VALUE(0, 90), 2)                                        AS tax_amount,
    ROUND(DBMS_RANDOM.VALUE(1, 10000), 2)                                     AS total_amount,
    DBMS_RANDOM.STRING('U', 8)                                                AS shipping_city,
    CASE WHEN MOD(LEVEL, 10) = 0 THEN DBMS_RANDOM.STRING('X', 8) END          AS coupon_code,
    DBMS_RANDOM.STRING('A', 60)                                               AS notes
FROM dual
CONNECT BY LEVEL <= :batch_rows
"""


def check_ident(name: str) -> str:
    if not _IDENT.match(name):
        raise ValueError(f"unsafe identifier: {name!r}")
    return name.upper()


def batch_plan(total_rows: int, batch_size: int) -> list[tuple[int, int]]:
    """Return (first_order_id, rows_in_batch) for each batch. order_ids start at 1."""
    if total_rows < 1 or batch_size < 1:
        raise ValueError("rows and batch size must be positive")
    plan, start = [], 1
    while start <= total_rows:
        n = min(batch_size, total_rows - start + 1)
        plan.append((start, n))
        start += n
    return plan


def connect():
    import oracledb

    dsn = f"{os.environ.get('ORACLE_HOST', 'localhost')}:{os.environ.get('ORACLE_PORT', '1521')}/{os.environ.get('ORACLE_SERVICE', 'FREEPDB1')}"
    return oracledb.connect(
        user=os.environ.get("ORACLE_USER", "migrator"),
        password=os.environ["ORACLE_APP_PASSWORD"],
        dsn=dsn,
    )


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--rows", type=int, default=1_000_000)
    ap.add_argument("--batch", type=int, default=1_000_000)
    ap.add_argument("--table", default=TABLE)
    ap.add_argument("--recreate", action="store_true", help="drop the table first if it exists")
    args = ap.parse_args(argv)

    table = check_ident(args.table)
    conn = connect()
    cur = conn.cursor()

    cur.execute("SELECT COUNT(*) FROM user_tables WHERE table_name = :t", t=table)
    exists = cur.fetchone()[0] == 1
    if exists and args.recreate:
        cur.execute(f"DROP TABLE {table} PURGE")
        exists = False
    if not exists:
        cur.execute(DDL.format(table=table))
        print(f"Created {table} (no primary key, no index)")

    done, t0 = 0, time.time()
    for start, n in batch_plan(args.rows, args.batch):
        cur.execute(INSERT_BATCH.format(table=table), first_id=start, batch_rows=n)
        conn.commit()
        done += n
        rate = done / max(time.time() - t0, 1e-9)
        print(f"  loaded {done:>12,} / {args.rows:,} rows  ({rate:,.0f} rows/s)")

    cur.execute(f"SELECT COUNT(*) FROM {table}")
    print(f"Row count in {table}: {cur.fetchone()[0]:,}")
    conn.close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
