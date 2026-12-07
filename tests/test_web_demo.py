"""Tests for the stateless web demo API (api/engine.py)."""
import os
import sys

import pytest

sys.path.insert(0, os.path.join(os.path.dirname(os.path.dirname(__file__)), "api"))
import engine  # noqa: E402


def call(files=None, **kw):
    kw.setdefault("memtable_limit", 4)
    return engine.run(dict(kw, files=files))


def test_sample_then_reads_survive_round_trips():
    r = call(op="sample")
    assert len(r["state"]["sstables"]) == 2
    files = r["files"]
    assert call(files, op="get", key="apple")["result"] == "green (updated)"
    r = call(files, op="get", key="banana")
    assert r["result"] is None and "tombstone" in r["message"]
    r = call(files, op="compact")
    assert len(r["state"]["sstables"]) == 1
    r = call(r["files"], op="scan", start="b", end="g")
    assert [k for k, _ in r["result"]] == ["cherry", "date", "elderberry", "fig"]


def test_wal_is_replayed_from_browser_files():
    r = call(op="put", key="k", value="v")
    assert r["state"]["memtable"] == [["k", "v"]]
    r2 = call(r["files"], op="get", key="k")
    assert r2["result"] == "v" and r2["recovered_from_wal"] == 1


@pytest.mark.parametrize("files", [{"../evil": "x"}, {"LOCK": ""}, "nope", {"wal.log": 5}])
def test_rejects_bad_files(files):
    with pytest.raises(engine.DemoError):
        call(files, op="state")


def test_rejects_bad_input():
    with pytest.raises(engine.DemoError):
        call(op="put", key="", value="v")
    with pytest.raises(engine.DemoError):
        call(op="drop_tables")
    with pytest.raises(engine.DemoError):
        call(op="state", memtable_limit=1000)
