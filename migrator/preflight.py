"""Pre-flight checks before a migration: is Oracle reachable, does the table exist, is S3 up?

    python -m migrator.preflight --config configs/orders_wide.yaml

Exit code 0 when every check passes, 1 otherwise. Airflow runs this first so a broken
connection fails in seconds instead of after Spark has started.
"""
from __future__ import annotations

import argparse
import socket
import sys
from urllib.parse import urlparse

from migrator import config as config_mod


def check_oracle(cfg, connect=None) -> tuple[bool, str]:
    s = cfg.source
    try:
        if connect is None:
            import oracledb
            connect = oracledb.connect
        conn = connect(user=s.user, password=s.password, dsn=f"{s.host}:{s.port}/{s.service}")
    except Exception as exc:  # noqa: BLE001
        return False, f"cannot connect to Oracle at {s.host}:{s.port}/{s.service}: {exc}"
    try:
        cur = conn.cursor()
        cur.execute("SELECT COUNT(*) FROM all_tables WHERE owner = :o AND table_name = :t",
                    o=s.schema, t=s.table)
        if cur.fetchone()[0] != 1:
            return False, f"table {s.qualified_table} not found"
        cur.execute(f"SELECT COUNT(*) FROM {s.qualified_table}")  # identifiers validated in config
        rows = cur.fetchone()[0]
        return True, f"Oracle OK: {s.qualified_table} has {rows:,} rows"
    finally:
        conn.close()


def check_s3(cfg, timeout: float = 5.0) -> tuple[bool, str]:
    u = urlparse(cfg.target.endpoint)
    port = u.port or (443 if u.scheme == "https" else 80)
    try:
        socket.create_connection((u.hostname, port), timeout=timeout).close()
        return True, f"S3 endpoint OK: {u.hostname}:{port} is reachable"
    except OSError as exc:
        return False, f"cannot reach S3 endpoint {u.hostname}:{port}: {exc}"


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description="Check source and target before a migration")
    ap.add_argument("--config", required=True)
    args = ap.parse_args(argv)
    try:
        cfg = config_mod.load(args.config)
    except config_mod.ConfigError as exc:
        print(f"FAIL config: {exc}")
        return 1
    print(f"OK   config: {args.config} ({cfg.source.qualified_table} -> "
          f"{cfg.target.iceberg.full_name if cfg.target.iceberg else cfg.target.path})")
    ok = True
    for check in (check_oracle, check_s3):
        passed, msg = check(cfg)
        print(("OK   " if passed else "FAIL ") + msg)
        ok = ok and passed
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
