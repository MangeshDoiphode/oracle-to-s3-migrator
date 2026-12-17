from datetime import datetime
from decimal import Decimal

import pytest

from migrator import reconcile
from migrator.reconcile import ROW_COUNT, compare, metric_plan, oracle_aggregate_query

COLS = [("ORDER_ID", "numeric"), ("NOTES", "string"), ("ORDER_TS", "temporal"),
        ("SCORE", "float"), ("BLOB_COL", "other"), ("MIG_SLICE", "numeric")]


def names(plan):
    return [m.name for m in plan]


def test_plan_has_the_right_checks_per_kind():
    assert names(metric_plan(COLS)) == [
        ROW_COUNT,
        "ORDER_ID__COUNT", "ORDER_ID__SUM",
        "NOTES__COUNT", "NOTES__SUM_LENGTH",
        "ORDER_TS__COUNT", "ORDER_TS__MIN", "ORDER_TS__MAX",
        "SCORE__COUNT", "SCORE__SUM",
        "BLOB_COL__COUNT",
    ]


def test_slice_column_is_never_checked():
    assert not any("MIG_SLICE" in n for n in names(metric_plan(COLS)))


def test_rejects_odd_column_names():
    with pytest.raises(ValueError):
        metric_plan([("bad name", "string")])


def test_oracle_query_scans_once_grouped_by_slice():
    plan = metric_plan([("NOTES", "string")])
    q = oracle_aggregate_query("(SELECT ...) mig", plan)
    assert q == ("(SELECT MIG_SLICE, COUNT(*) AS MIG_ROW_COUNT, COUNT(NOTES) AS NOTES__COUNT, "
                 "SUM(LENGTH(NOTES)) AS NOTES__SUM_LENGTH FROM (SELECT ...) mig GROUP BY MIG_SLICE) recon")


def side(rows=100, total="1234.50", length=6000, ts_max=datetime(2026, 1, 2), score=0.3):
    return {ROW_COUNT: rows, "ORDER_ID__COUNT": rows, "ORDER_ID__SUM": total,
            "NOTES__COUNT": rows, "NOTES__SUM_LENGTH": length,
            "ORDER_TS__COUNT": rows, "ORDER_TS__MIN": datetime(2025, 1, 1), "ORDER_TS__MAX": ts_max,
            "SCORE__COUNT": rows, "SCORE__SUM": score, "BLOB_COL__COUNT": rows}


PLAN = metric_plan(COLS)


def test_identical_slices_pass():
    r = compare({0: side(), 1: side()}, {0: side(), 1: side()}, PLAN)
    assert r["status"] == "PASS" and r["slices_failed"] == []


def test_oracle_decimals_equal_spark_values():
    # Oracle sends NUMBER as Decimal('1234.5000000000'); Spark sends Decimal('1234.50') or int.
    src = side(rows=Decimal("100.0000000000"), total=Decimal("1234.5000000000"), length=Decimal("6000"))
    tgt = side(rows=100, total=Decimal("1234.50"), length=6000)
    assert compare({0: src}, {0: tgt}, PLAN)["status"] == "PASS"


def test_changed_number_fails_only_that_slice():
    r = compare({0: side(), 1: side()}, {0: side(), 1: side(total="1234.51")}, PLAN)
    assert r["status"] == "FAIL" and r["slices_failed"] == [1]
    assert r["slices"][1]["mismatches"][0]["check"] == "ORDER_ID__SUM"


def test_truncated_text_fails():
    r = compare({0: side()}, {0: side(length=5990)}, PLAN)
    assert r["slices"][0]["mismatches"][0]["check"] == "NOTES__SUM_LENGTH"


def test_shifted_timestamp_fails():
    r = compare({0: side()}, {0: side(ts_max=datetime(2026, 1, 2, 5, 30))}, PLAN)
    assert r["status"] == "FAIL"


def test_float_within_tolerance_passes_outside_fails():
    assert compare({0: side(score=0.3)}, {0: side(score=0.1 + 0.2)}, PLAN)["status"] == "PASS"
    assert compare({0: side(score=0.3)}, {0: side(score=0.31)}, PLAN)["status"] == "FAIL"


def test_missing_rows_fail():
    r = compare({0: side(rows=100)}, {0: side(rows=99)}, PLAN)
    assert ROW_COUNT in [m["check"] for m in r["slices"][0]["mismatches"]]


def test_missing_slice_fails():
    r = compare({0: side(), 1: side()}, {0: side()}, PLAN)
    assert r["slices_failed"] == [1]
    assert r["slices"][1]["mismatches"][0]["problem"] == "slice missing in target"


def test_null_vs_value_fails_and_null_vs_null_passes():
    a, b = side(), side()
    a["ORDER_ID__SUM"] = None
    assert compare({0: a}, {0: b}, PLAN)["status"] == "FAIL"
    b["ORDER_ID__SUM"] = None
    assert compare({0: a}, {0: b}, PLAN)["status"] == "PASS"


def test_empty_is_not_a_pass():
    assert compare({}, {}, PLAN)["status"] == "FAIL"


def test_report_text():
    r = compare({0: side()}, {0: side(rows=99)}, PLAN)
    text = reconcile.format_report(r)
    assert "Overall: FAIL (1 slices, 1 failed)" in text
    assert "MIG_ROW_COUNT oracle=100 target=99" in text
