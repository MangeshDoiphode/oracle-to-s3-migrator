import threading
import time

import pytest

from migrator.orchestrator import SimulatedFailure, run_slices
from migrator.state import DONE, FAILED, PENDING, RunState


def new_state(tmp_path, n=4):
    return RunState.new(tmp_path / "s.json", {"t": 1}, n)


def test_all_slices_done(tmp_path):
    s = new_state(tmp_path)
    out = run_slices(s, s.to_do(), lambda i: 10 + i, max_parallel=2)
    assert sorted(out.done) == [0, 1, 2, 3] and out.failed == []
    assert s.all_done() and s.total_rows() == 46


def test_failed_slice_is_recorded_and_others_finish(tmp_path):
    s = new_state(tmp_path)

    def copy(i):
        if i == 2:
            raise ValueError("ORA-01555 snapshot too old")
        return 1

    out = run_slices(s, s.to_do(), copy, max_parallel=4)
    assert out.failed == [2] and sorted(out.done) == [0, 1, 3]
    assert s.status(2) == FAILED and "ORA-01555" in s.data["slices"]["2"]["error"]


def test_resume_redoes_only_unfinished_slices(tmp_path):
    s = new_state(tmp_path)
    run_slices(s, s.to_do(), lambda i: (_ for _ in ()).throw(RuntimeError("x")) if i in (1, 3) else 5,
               max_parallel=4)
    resumed = RunState.load(tmp_path / "s.json")
    assert resumed.to_do() == [1, 3]
    calls = []
    run_slices(resumed, resumed.to_do(), lambda i: calls.append(i) or 5, max_parallel=4)
    assert sorted(calls) == [1, 3] and resumed.all_done()
    assert resumed.data["slices"]["1"]["attempts"] == 2


def test_simulated_failure_stops_and_leaves_rest_to_do(tmp_path):
    s = new_state(tmp_path)
    stop = threading.Event()
    aborted = []

    def copy(i):
        if i == 0:
            return 7                      # finishes at once
        stop.wait(5)                      # others are "still copying"
        raise RuntimeError("job cancelled")

    def on_abort():
        aborted.append(True)
        stop.set()                        # like spark.cancelAllJobs()

    with pytest.raises(SimulatedFailure):
        run_slices(s, s.to_do(), copy, max_parallel=4, on_abort=on_abort, fail_after=1)
    assert aborted
    assert s.status(0) == DONE
    assert [s.status(i) for i in (1, 2, 3)] == [PENDING] * 3   # stopped, not FAILED
    assert s.to_do() == [1, 2, 3]


def test_slices_not_started_stay_pending_on_stop(tmp_path):
    s = new_state(tmp_path, n=3)

    def copy(i):
        time.sleep(0.05)
        return 1

    with pytest.raises(SimulatedFailure):
        run_slices(s, s.to_do(), copy, max_parallel=1, fail_after=1)
    assert s.slices_with(DONE) == [0] and s.to_do() == [1, 2]


def test_slices_started_after_the_stop_keep_being_cancelled(tmp_path):
    """With 2 workers, slices 2 and 3 can start just after the stop; repeated cancels end them."""
    s = new_state(tmp_path)
    started = []
    gate = threading.Event()

    def copy(i):
        started.append(i)
        if i in (0, 1):
            gate.wait(2)
            return 1
        cancelled.wait(10)       # a long copy that only ends when cancelled
        raise RuntimeError("job cancelled")

    cancelled = threading.Event()
    calls = []

    def on_abort():
        calls.append(1)
        if len(calls) >= 2:      # the first cancel "misses" a job submitted late
            cancelled.set()

    gate.set()
    with pytest.raises(SimulatedFailure):
        run_slices(s, s.to_do(), copy, max_parallel=2, on_abort=on_abort, fail_after=2)
    assert s.slices_with(DONE) == [0, 1]
    assert s.to_do() == [2, 3]
    assert len(calls) >= 2
