"""Copy slices in parallel, each as its own job, recording progress in the run state.

No Spark here: the real copy is passed in as `copy_slice(i) -> rows`, which keeps this logic
testable. A slice is marked DONE only after its files are fully written, so a crash at any
moment loses at most the slices that were still running.
"""
from __future__ import annotations

import logging
import threading
import time
from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, wait
from dataclasses import dataclass, field
from typing import Callable

from migrator.state import RunState

log = logging.getLogger("migrator")


class SimulatedFailure(RuntimeError):
    """Raised by --simulate-failure-after, to test resuming without waiting for a real crash."""


@dataclass
class Outcome:
    done: list[int] = field(default_factory=list)
    failed: list[int] = field(default_factory=list)
    stopped: bool = False  # interrupted or simulated failure


def run_slices(state: RunState, slices: list[int], copy_slice: Callable[[int], int],
               max_parallel: int, on_abort: Callable[[], None] = lambda: None,
               fail_after: int | None = None) -> Outcome:
    out = Outcome()
    abort = threading.Event()

    def work(i: int) -> None:
        if abort.is_set():
            # The stop came while this slice was waiting for a free worker: don't start it.
            # (Without this check, a slice could start just after the stop, miss the
            # cancel, and copy for minutes only to be thrown away.)
            state.mark_pending(i)
            raise RuntimeError("stopped before start")
        state.mark_running(i)
        started = time.time()
        try:
            rows = copy_slice(i)
        except BaseException as exc:  # noqa: BLE001 - record any failure against the slice
            if abort.is_set():
                state.mark_pending(i)  # stopped on purpose: not a real failure
            else:
                state.mark_failed(i, f"{type(exc).__name__}: {exc}")
                log.error("Slice %d failed: %s", i, exc)
            raise
        if abort.is_set():
            state.mark_pending(i)  # finished after the stop was called; redo it to be safe
            raise RuntimeError("stopped")
        state.mark_done(i, rows, time.time() - started)
        log.info("Slice %d done: %s rows in %.1fs", i, f"{rows:,}", time.time() - started)

    pool = ThreadPoolExecutor(max_workers=max(1, max_parallel), thread_name_prefix="slice")
    futures = {pool.submit(work, i): i for i in slices}
    pending = set(futures)
    try:
        while pending:
            finished, pending = wait(pending, return_when=FIRST_COMPLETED)
            for f in finished:
                i = futures[f]
                if f.exception() is None:
                    out.done.append(i)
                elif not abort.is_set():
                    out.failed.append(i)
            if fail_after is not None and len(out.done) >= fail_after and pending:
                abort.set()
                on_abort()
                raise SimulatedFailure(f"simulated failure after {len(out.done)} finished slices")
    except (KeyboardInterrupt, SimulatedFailure):
        abort.set()
        out.stopped = True
        on_abort()
        for f in pending:
            if f.cancel():  # never started: back to PENDING
                state.mark_pending(futures[f])
        # A slice that was still setting up when we cancelled may submit its Spark job a
        # moment later, after the cancel. Keep cancelling every 2 seconds until all stop.
        remaining = {f for f in futures if not f.done()}
        while remaining:
            on_abort()
            _, remaining = wait(remaining, timeout=2)
        pool.shutdown(wait=True, cancel_futures=True)
        raise
    pool.shutdown(wait=True)
    return out
