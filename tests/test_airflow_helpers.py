import json
import socket
from types import SimpleNamespace

from migrator import envfile, preflight, summary


def test_envfile_reads_values_and_ignores_comments(tmp_path):
    p = tmp_path / ".env"
    p.write_text("# comment\nORACLE_HOST=localhost\nexport S3_KEY='abc'\nEMPTY=\nnot a line\n")
    assert envfile.load(p) == {"ORACLE_HOST": "localhost", "S3_KEY": "abc", "EMPTY": ""}


def test_envfile_missing_file_is_empty(tmp_path):
    assert envfile.load(tmp_path / "nope") == {}


def cfg():
    src = SimpleNamespace(user="u", password="p", host="h", port=1521, service="S",
                          schema="MIGRATOR", table="ORDERS_WIDE", qualified_table="MIGRATOR.ORDERS_WIDE")
    return SimpleNamespace(source=src, target=SimpleNamespace(endpoint="http://127.0.0.1:1"))


class FakeConn:
    def __init__(self, results):
        self.results = list(results)

    def cursor(self):
        return self

    def execute(self, sql, **kw):
        self.last = sql

    def fetchone(self):
        return (self.results.pop(0),)

    def close(self):
        pass


def test_oracle_check_passes_with_row_count():
    ok, msg = preflight.check_oracle(cfg(), connect=lambda **kw: FakeConn([1, 10_000_000]))
    assert ok and "10,000,000 rows" in msg


def test_oracle_check_missing_table():
    ok, msg = preflight.check_oracle(cfg(), connect=lambda **kw: FakeConn([0]))
    assert not ok and "not found" in msg


def test_oracle_check_connection_error():
    def boom(**kw):
        raise RuntimeError("DPY-6005")
    ok, msg = preflight.check_oracle(cfg(), connect=boom)
    assert not ok and "DPY-6005" in msg


def test_s3_check_reports_unreachable_and_reachable():
    ok, _ = preflight.check_s3(cfg(), timeout=0.5)
    assert not ok
    srv = socket.socket(); srv.bind(("127.0.0.1", 0)); srv.listen()
    c = cfg(); c.target.endpoint = f"http://127.0.0.1:{srv.getsockname()[1]}"
    ok, msg = preflight.check_s3(c)
    srv.close()
    assert ok and "reachable" in msg


def test_summary_picks_latest_report(tmp_path):
    (tmp_path / "orders_wide_20261212T100000.json").write_text(json.dumps({"status": "FAIL"}))
    (tmp_path / "orders_wide_20261213T100000.json").write_text(json.dumps({"status": "PASS"}))
    path, rep = summary.latest_report(str(tmp_path), "ORDERS_WIDE")
    assert path.name.endswith("20261213T100000.json") and rep["status"] == "PASS"
    assert summary.latest_report(str(tmp_path), "other") == (None, None)
