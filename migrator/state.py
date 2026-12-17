"""Run state: which slices of a migration are finished, so a failed run can resume.

The state is a small JSON file per table (state/orders_wide.json), easy to read with `cat`.
In production the same record would live in a database table or DynamoDB; the logic is the same.

A slice moves PENDING -> RUNNING -> DONE (or FAILED). On resume, everything that is not DONE
is copied again; a slice left RUNNING by a crash is treated as not finished.
"""
from __future__ import annotations

import json
import os
import threading
from datetime import datetime
from pathlib import Path

PENDING, RUNNING, DONE, FAILED = "PENDING", "RUNNING", "DONE", "FAILED"


def _now() -> str:
    return datetime.now().isoformat(timespec="seconds")


class RunState:
    """Thread-safe state of one migration run, saved to disk after every change."""

    def __init__(self, path: Path, data: dict):
        self.path = Path(path)
        self.data = data
        self._lock = threading.Lock()

    # ----- creating and loading -------------------------------------------------
    @classmethod
    def new(cls, path: Path, signature: dict, num_slices: int) -> "RunState":
        data = {
            "signature": signature,
            "run_id": datetime.now().strftime("%Y%m%dT%H%M%S"),
            "started": _now(),
            "updated": _now(),
            "published": None,  # Iceberg snapshot id once the staged slices are published
            "slices": {str(i): {"status": PENDING, "rows": None, "seconds": None,
                                "attempts": 0, "finished": None, "error": None}
                       for i in range(num_slices)},
        }
        state = cls(path, data)
        state.save()
        return state

    @classmethod
    def load(cls, path: Path) -> "RunState | None":
        path = Path(path)
        if not path.exists():
            return None
        return cls(path, json.loads(path.read_text(encoding="utf-8")))

    def save(self) -> None:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self.data["updated"] = _now()
        tmp = self.path.with_suffix(".tmp")
        tmp.write_text(json.dumps(self.data, indent=2), encoding="utf-8")
        os.replace(tmp, self.path)  # atomic: a crash never leaves a half-written file

    # ----- questions ------------------------------------------------------------
    @property
    def signature(self) -> dict:
        return self.data["signature"]

    @property
    def run_id(self) -> str:
        return self.data["run_id"]

    def status(self, i: int) -> str:
        return self.data["slices"][str(i)]["status"]

    def slices_with(self, *statuses: str) -> list[int]:
        return sorted(int(k) for k, v in self.data["slices"].items() if v["status"] in statuses)

    def to_do(self) -> list[int]:
        return self.slices_with(PENDING, RUNNING, FAILED)

    def all_done(self) -> bool:
        return not self.to_do()

    @property
    def published(self):
        return self.data.get("published")

    def mark_published(self, snapshot_id) -> None:
        with self._lock:
            self.data["published"] = snapshot_id
            self.save()

    def total_rows(self) -> int:
        return sum(v["rows"] or 0 for v in self.data["slices"].values())

    # ----- changes (each one is saved immediately) --------------------------------
    def _update(self, i: int, **fields) -> None:
        with self._lock:
            self.data["slices"][str(i)].update(fields)
            self.save()

    def mark_running(self, i: int) -> None:
        with self._lock:
            s = self.data["slices"][str(i)]
            s.update(status=RUNNING, error=None, attempts=s["attempts"] + 1)
            self.save()

    def mark_done(self, i: int, rows: int, seconds: float) -> None:
        self._update(i, status=DONE, rows=rows, seconds=round(seconds, 1), finished=_now(), error=None)

    def mark_failed(self, i: int, error: str) -> None:
        self._update(i, status=FAILED, error=error[:500])

    def mark_pending(self, i: int) -> None:
        self._update(i, status=PENDING)

    def summary(self) -> str:
        pub = self.data.get("published")
        lines = [f"Run {self.run_id} (started {self.data['started']}, updated {self.data['updated']})"
                 + (f", published as snapshot {pub}" if pub else ""),
                 f"{'Slice':>5}  {'Status':<8}  {'Rows':>12}  {'Seconds':>8}  {'Tries':>5}  Finished"]
        for k in sorted(self.data["slices"], key=int):
            s = self.data["slices"][k]
            rows = "-" if s["rows"] is None else f"{s['rows']:,}"
            secs = "-" if s["seconds"] is None else f"{s['seconds']:.1f}"
            lines.append(f"{k:>5}  {s['status']:<8}  {rows:>12}  {secs:>8}  {s['attempts']:>5}  {s['finished'] or '-'}")
            if s["error"]:
                lines.append(f"        error: {s['error'][:200]}")
        return "\n".join(lines)
