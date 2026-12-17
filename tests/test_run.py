from types import SimpleNamespace

from migrator.run import is_complete
from migrator.state import RunState


def cfg(iceberg):
    return SimpleNamespace(target=SimpleNamespace(iceberg=object() if iceberg else None))


def finished_state(tmp_path):
    s = RunState.new(tmp_path / "s.json", {"t": 1}, 2)
    for i in (0, 1):
        s.mark_running(i); s.mark_done(i, 1, 0.1)
    return s


def test_parquet_run_is_complete_when_slices_are_done(tmp_path):
    assert is_complete(finished_state(tmp_path), cfg(iceberg=False))


def test_iceberg_run_needs_publish_too(tmp_path):
    s = finished_state(tmp_path)
    assert not is_complete(s, cfg(iceberg=True))   # next run resumes: publish only, no re-copy
    s.mark_published(123)
    assert is_complete(s, cfg(iceberg=True))


def test_unfinished_slices_are_never_complete(tmp_path):
    s = RunState.new(tmp_path / "s.json", {"t": 1}, 2)
    assert not is_complete(s, cfg(iceberg=False))
