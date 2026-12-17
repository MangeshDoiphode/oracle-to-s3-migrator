import pytest

from migrator.partitioner import SLICE_COL, build_predicates, slice_count, slice_expression, source_query


def test_one_predicate_per_slice():
    assert build_predicates("rowid_hash", 4) == [f"{SLICE_COL} = {i}" for i in range(4)]


def test_none_is_one_slice():
    assert build_predicates("none", 16) == [f"{SLICE_COL} = 0"]
    assert slice_expression("none", 16) == "CAST(0 AS NUMBER(5))"


def test_hash_buckets_are_zero_to_n_minus_one():
    assert slice_expression("rowid_hash", 8) == "CAST(ORA_HASH(src.ROWID, 7) AS NUMBER(5))"


def test_single_partition_hash_is_one_slice():
    assert slice_count("rowid_hash", 1) == 1
    assert slice_expression("rowid_hash", 1) == "CAST(0 AS NUMBER(5))"


def test_source_query_adds_slice_column():
    q = source_query("MIGRATOR.ORDERS_WIDE", "rowid_hash", 4)
    assert q == ("(SELECT src.*, CAST(ORA_HASH(src.ROWID, 3) AS NUMBER(5)) AS MIG_SLICE "
                 "FROM MIGRATOR.ORDERS_WIDE src) mig")


def test_rejects_bad_input():
    with pytest.raises(ValueError):
        slice_count("rowid_hash", 0)
    with pytest.raises(ValueError):
        slice_count("range", 4)
