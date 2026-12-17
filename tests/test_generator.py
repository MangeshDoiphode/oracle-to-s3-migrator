import pytest

from generator.generate import INSERT_BATCH, batch_plan, check_ident


def test_batches_cover_all_rows_without_gaps():
    plan = batch_plan(2_500_000, 1_000_000)
    assert plan == [(1, 1_000_000), (1_000_001, 1_000_000), (2_000_001, 500_000)]


def test_exact_multiple():
    assert batch_plan(2000, 1000) == [(1, 1000), (1001, 1000)]


def test_rejects_bad_sizes():
    with pytest.raises(ValueError):
        batch_plan(0, 10)


def test_identifier_check():
    assert check_ident("orders_wide") == "ORDERS_WIDE"
    with pytest.raises(ValueError):
        check_ident("x; drop table y")


def test_bind_names_are_not_reserved_words():
    # Regression test for ORA-01745: :start is reserved in Oracle.
    assert ":first_id" in INSERT_BATCH and ":batch_rows" in INSERT_BATCH
    assert ":start" not in INSERT_BATCH
