"""Reconciliation logic: which checks to run, how to phrase them for Oracle, how to compare.

Pure Python (no Spark), so it is fully unit-tested.

For every slice we compute the same set of aggregates in Oracle and on the target files:
  * MIG_ROW_COUNT        rows in the slice
  * <COL>__COUNT         non-null values per column    -> catches values lost as NULL
  * <COL>__SUM           sum of each number column      -> catches changed or rounded numbers
  * <COL>__SUM_LENGTH    total text length per column   -> catches truncated strings
  * <COL>__MIN / __MAX   earliest and latest timestamp  -> catches shifted dates

We do not hash whole rows: Oracle and Spark use different hash functions, so the same row
would give different hashes. Counts, sums and lengths mean the same thing in both engines,
so they can be compared exactly.
"""
from __future__ import annotations

import math
import re
from dataclasses import dataclass
from decimal import Decimal, InvalidOperation

from migrator.partitioner import SLICE_COL

ROW_COUNT = "MIG_ROW_COUNT"
_IDENT = re.compile(r"^[A-Za-z][A-Za-z0-9_$#]*$")
KINDS = {"numeric", "float", "string", "temporal", "other"}


@dataclass(frozen=True)
class Metric:
    name: str          # alias used on both sides, e.g. TOTAL_AMOUNT__SUM
    column: str | None  # None for the row count
    agg: str           # count_rows | count | sum | sum_length | min | max
    kind: str          # the column's kind; decides how values are compared


def metric_plan(columns: list[tuple[str, str]]) -> list[Metric]:
    """Build the list of checks from (column name, kind) pairs."""
    plan = [Metric(ROW_COUNT, None, "count_rows", "numeric")]
    for name, kind in columns:
        if name.upper() == SLICE_COL:
            continue
        if kind not in KINDS:
            raise ValueError(f"unknown kind {kind!r} for column {name}")
        if not _IDENT.match(name):
            raise ValueError(f"column name {name!r} is not a plain Oracle identifier")
        col = name.upper()
        aggs = ["count"]
        if kind in ("numeric", "float"):
            aggs.append("sum")
        elif kind == "string":
            aggs.append("sum_length")
        elif kind == "temporal":
            aggs += ["min", "max"]
        for agg in aggs:
            alias = f"{col}__{agg.upper()}"
            if len(alias) > 128:
                raise ValueError(f"column name too long for a check alias: {col}")
            plan.append(Metric(alias, col, agg, kind))
    return plan


_ORACLE_SQL = {
    "count_rows": "COUNT(*)",
    "count": "COUNT({c})",
    "sum": "SUM({c})",
    "sum_length": "SUM(LENGTH({c}))",
    "min": "MIN({c})",
    "max": "MAX({c})",
}


def oracle_aggregate_query(source_query: str, plan: list[Metric]) -> str:
    """One query that scans the source once and returns one row of checks per slice."""
    exprs = [f"{_ORACLE_SQL[m.agg].format(c=m.column)} AS {m.name}" for m in plan]
    return (
        f"(SELECT {SLICE_COL}, " + ", ".join(exprs)
        + f" FROM {source_query} GROUP BY {SLICE_COL}) recon"
    )


def _same(a, b, kind: str, float_tolerance: float) -> bool:
    if a is None or b is None:
        return a is None and b is None
    if kind == "float":
        return math.isclose(float(a), float(b), rel_tol=float_tolerance, abs_tol=0.0)
    if kind in ("numeric", "string", "other"):  # counts, sums, lengths: exact
        try:
            return Decimal(str(a)) == Decimal(str(b))
        except InvalidOperation:
            return a == b
    return a == b  # temporal min/max


def _kind_for_compare(m: Metric) -> str:
    # Counts and lengths are always whole numbers, whatever the column's kind.
    if m.agg in ("count_rows", "count", "sum_length"):
        return "numeric"
    return m.kind


def compare(source: dict[int, dict], target: dict[int, dict], plan: list[Metric],
            float_tolerance: float = 1e-9) -> dict:
    """Compare per-slice checks. Returns a report dict with a PASS/FAIL per slice."""
    slices = []
    for sl in sorted(set(source) | set(target)):
        s_row, t_row = source.get(sl), target.get(sl)
        mismatches = []
        if s_row is None or t_row is None:
            where = "target" if t_row is None else "source"
            mismatches.append({"check": "slice", "problem": f"slice missing in {where}"})
        else:
            for m in plan:
                sv, tv = s_row.get(m.name), t_row.get(m.name)
                if not _same(sv, tv, _kind_for_compare(m), float_tolerance):
                    mismatches.append({"check": m.name, "source": sv, "target": tv})
        slices.append({
            "slice": sl,
            "source_rows": (s_row or {}).get(ROW_COUNT),
            "target_rows": (t_row or {}).get(ROW_COUNT),
            "checks": len(plan),
            "status": "PASS" if not mismatches else "FAIL",
            "mismatches": mismatches,
        })
    failed = [s["slice"] for s in slices if s["status"] == "FAIL"]
    return {
        "status": "PASS" if slices and not failed else "FAIL",
        "slices_checked": len(slices),
        "slices_failed": failed,
        "checks_per_slice": len(plan),
        "slices": slices,
    }


def format_report(report: dict, max_details: int = 10) -> str:
    """A small console table, plus details of the first few mismatches."""
    def n(v):
        return "-" if v is None else f"{int(Decimal(str(v))):,}"

    lines = [f"{'Slice':>5}  {'Oracle rows':>14}  {'Target rows':>14}  {'Checks':>6}  Status"]
    for s in report["slices"]:
        lines.append(f"{s['slice']:>5}  {n(s['source_rows']):>14}  {n(s['target_rows']):>14}  "
                     f"{s['checks']:>6}  {s['status']}")
    lines.append(f"Overall: {report['status']} ({report['slices_checked']} slices, "
                 f"{len(report['slices_failed'])} failed)")
    shown = 0
    for s in report["slices"]:
        for mm in s["mismatches"]:
            if shown == max_details:
                lines.append("  ... more mismatches in the JSON report")
                return "\n".join(lines)
            if "problem" in mm:
                lines.append(f"  slice {s['slice']}: {mm['problem']}")
            else:
                lines.append(f"  slice {s['slice']}: {mm['check']} oracle={mm['source']} target={mm['target']}")
            shown += 1
    return "\n".join(lines)
