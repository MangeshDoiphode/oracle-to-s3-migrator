"""Split one big table into N non-overlapping slices without needing a key.

Oracle gives every row a ROWID (its physical address). ORA_HASH(ROWID, N-1) turns that
address into a bucket number from 0 to N-1, so every row belongs to exactly one slice.

The slice number is added to the source query as a real column, MIG_SLICE. That has two
benefits:
  * Spark reads one slice per task with a simple filter: WHERE MIG_SLICE = i
  * The slice number is written into the output, so validation can compare Oracle and
    S3 slice by slice (and, later, a failed slice can be re-run on its own).

Trade-off, stated honestly: with no index, every slice query scans the whole table, so
source I/O is roughly N full scans (see docs/benchmarks.md).
"""
from __future__ import annotations

SLICE_COL = "MIG_SLICE"


def slice_count(strategy: str, num_partitions: int) -> int:
    if num_partitions < 1:
        raise ValueError("num_partitions must be at least 1")
    if strategy == "none":
        return 1
    if strategy == "rowid_hash":
        return num_partitions
    raise ValueError(f"Unknown strategy {strategy!r}")


def slice_expression(strategy: str, num_partitions: int) -> str:
    """SQL that gives each row its slice number."""
    n = slice_count(strategy, num_partitions)
    if n == 1:
        return "CAST(0 AS NUMBER(5))"
    return f"CAST(ORA_HASH(src.ROWID, {n - 1}) AS NUMBER(5))"


def source_query(qualified_table: str, strategy: str, num_partitions: int) -> str:
    """The table expression Spark reads: the source rows plus their slice number."""
    expr = slice_expression(strategy, num_partitions)
    return f"(SELECT src.*, {expr} AS {SLICE_COL} FROM {qualified_table} src) mig"


def build_predicates(strategy: str, num_partitions: int) -> list[str]:
    """One WHERE-clause fragment per slice; together they cover every row exactly once."""
    return [f"{SLICE_COL} = {i}" for i in range(slice_count(strategy, num_partitions))]
