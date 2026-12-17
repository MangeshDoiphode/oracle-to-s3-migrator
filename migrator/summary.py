"""Print the outcome of the latest migration: slice progress and the latest validation report.

    python -m migrator.summary --config configs/orders_wide.yaml

Always exits 0: it is the last Airflow task and runs even when an earlier task failed,
so the run's log ends with a readable summary either way.
"""
from __future__ import annotations

import argparse
import json
from pathlib import Path

from migrator import config as config_mod
from migrator.state import RunState


def latest_report(report_dir: str, table: str) -> tuple[Path | None, dict | None]:
    files = sorted(Path(report_dir).glob(f"{table.lower()}_*.json"))
    if not files:
        return None, None
    return files[-1], json.loads(files[-1].read_text(encoding="utf-8"))


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description="Summarise the latest migration run")
    ap.add_argument("--config", required=True)
    args = ap.parse_args(argv)
    cfg = config_mod.load(args.config)

    state = RunState.load(Path(cfg.execution.state_dir) / f"{cfg.source.table.lower()}.json")
    print("=== Copy progress ===")
    print(state.summary() if state else "No saved run.")
    print(f"Rows copied: {state.total_rows():,}" if state else "")

    path, report = latest_report(cfg.validation.report_dir, cfg.source.table)
    print("\n=== Latest validation ===")
    if report is None:
        print("No validation report yet.")
    else:
        print(f"{report['status']} at {report.get('validated_at')} against {report.get('target')}: "
              f"{report['slices_checked']} slices, failed {report['slices_failed'] or 'none'} "
              f"({path})")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
