import json

from migrator.state import DONE, FAILED, PENDING, RUNNING, RunState

SIG = {"table": "MIGRATOR.ORDERS_WIDE", "num_partitions": 4}


def test_new_state_is_saved_with_all_slices_pending(tmp_path):
    s = RunState.new(tmp_path / "t.json", SIG, 4)
    saved = json.loads((tmp_path / "t.json").read_text())
    assert saved["signature"] == SIG
    assert s.to_do() == [0, 1, 2, 3] and not s.all_done()


def test_progress_survives_a_reload(tmp_path):
    s = RunState.new(tmp_path / "t.json", SIG, 4)
    s.mark_running(0); s.mark_done(0, 100, 1.23)
    s.mark_running(1); s.mark_failed(1, "boom")
    s.mark_running(2)                      # left RUNNING, as after a crash
    again = RunState.load(tmp_path / "t.json")
    assert again.status(0) == DONE and again.status(1) == FAILED and again.status(2) == RUNNING
    assert again.to_do() == [1, 2, 3]       # RUNNING and FAILED are redone
    assert again.total_rows() == 100
    assert again.data["slices"]["1"]["attempts"] == 1


def test_all_done(tmp_path):
    s = RunState.new(tmp_path / "t.json", SIG, 2)
    for i in (0, 1):
        s.mark_running(i); s.mark_done(i, 5, 0.1)
    assert s.all_done() and s.total_rows() == 10


def test_missing_file_means_no_state(tmp_path):
    assert RunState.load(tmp_path / "nope.json") is None


def test_summary_mentions_errors(tmp_path):
    s = RunState.new(tmp_path / "t.json", SIG, 1)
    s.mark_running(0); s.mark_failed(0, "ORA-12541: no listener")
    assert "ORA-12541" in s.summary() and FAILED in s.summary()


def test_mark_pending_resets_status(tmp_path):
    s = RunState.new(tmp_path / "t.json", SIG, 1)
    s.mark_running(0); s.mark_pending(0)
    assert s.status(0) == PENDING and s.status(0) != RUNNING


def test_published_flag_survives_reload(tmp_path):
    s = RunState.new(tmp_path / "t.json", SIG, 1)
    assert s.published is None
    s.mark_published(42)
    assert RunState.load(tmp_path / "t.json").published == 42
    assert "snapshot 42" in s.summary()


def test_old_state_files_without_published_key_still_load(tmp_path):
    s = RunState.new(tmp_path / "t.json", SIG, 1)
    del s.data["published"]; s.save()
    assert RunState.load(tmp_path / "t.json").published is None
