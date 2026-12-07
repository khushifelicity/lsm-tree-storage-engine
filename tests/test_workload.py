"""Workload loading/validation (FR-07, Rule 6) and runner (Rule 7) tests."""
from __future__ import annotations

import os

import pytest

pd = pytest.importorskip("pandas")

from lsm import WorkloadFormatError  # noqa: E402
from lsm_tools.runner import replay  # noqa: E402
from lsm_tools.workload import load_workload  # noqa: E402

REPO_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
SAMPLE = os.path.join(REPO_ROOT, "workloads", "sample.csv")


def _write(tmp_path, text, name="w.csv"):
    p = tmp_path / name
    p.write_text(text, encoding="utf-8")
    return str(p)


def test_sample_loads_cleanly():
    w = load_workload(SAMPLE)
    assert len(w.df) == 6
    assert w.excluded_rows == 0
    assert list(w.df["op"]) == ["PUT", "PUT", "GET", "PUT", "DELETE", "GET"]
    assert w.has_timestamps


def test_replaying_sample_gives_prd_expected_state(tmp_path):
    from lsm import LSMStore

    w = load_workload(SAMPLE)
    results, summary = replay(w.df, str(tmp_path / "db"), sync=False)
    assert summary.reads == 2 and summary.writes == 4
    assert list(results["result"]) == ["", "", "alice", "", "", ""]
    assert list(results["dataset_size"]) == [0, 1, 2, 2, 2, 1]
    assert (results["latency_us"] > 0).all()
    with LSMStore(tmp_path / "db", sync=False) as db:
        assert db.get("user:1001") == "alice_v2"
        assert db.get("user:1002") is None


def test_invalid_rows_are_excluded_and_reported(tmp_path):
    path = _write(tmp_path, (
        "seq,op,key,value,timestamp\n"
        "1,PUT,a,1,2026-10-01T10:00:00\n"
        "2,UPDATE,a,2,2026-10-01T10:00:01\n"   # bad op
        "3,PUT,,2,2026-10-01T10:00:02\n"       # empty key
        "4,PUT,b,,2026-10-01T10:00:03\n"       # PUT without value
        "x,GET,a,,2026-10-01T10:00:04\n"       # bad seq
        "6,GET,a,,not-a-date\n"                # bad timestamp
        "7, get ,a,,\n"                        # ok: case/space, no timestamp
        "8,DELETE,a,,\n"                       # ok: DELETE without value
    ))
    w = load_workload(path)
    assert w.total_rows == 8
    assert list(w.df["seq"]) == [1, 7, 8]
    assert [r.line for r in w.invalid] == [3, 4, 5, 6, 7]
    assert "UPDATE" in w.invalid[0].reason
    assert "first invalid row: line 3" in w.report()


def test_literal_na_value_stays_a_string(tmp_path):
    path = _write(tmp_path, "seq,op,key,value\n1,PUT,k,NA\n2,PUT,n,null\n")
    w = load_workload(path)
    assert list(w.df["value"]) == ["NA", "null"]
    assert not w.has_timestamps


def test_oversized_key_is_excluded(tmp_path):
    path = _write(tmp_path, "seq,op,key,value\n1,PUT," + "k" * 1025 + ",v\n")
    w = load_workload(path)
    assert len(w.df) == 0 and w.excluded_rows == 1


@pytest.mark.parametrize("text, needle", [
    ("seq,op,key\n1,PUT,a\n", "value"),
    ("", "empty"),
])
def test_bad_files_raise_workload_format_error(tmp_path, text, needle):
    with pytest.raises(WorkloadFormatError, match=needle):
        load_workload(_write(tmp_path, text))


def test_missing_file_raises_workload_format_error(tmp_path):
    with pytest.raises(WorkloadFormatError, match="not found"):
        load_workload(str(tmp_path / "nope.csv"))


def test_run_workload_cli_writes_results(tmp_path, capsys):
    import run_workload

    out = tmp_path / "results.csv"
    code = run_workload.main([SAMPLE, "--db", str(tmp_path / "db"),
                              "--out", str(out), "--no-sync"])
    assert code == 0
    df = pd.read_csv(out)
    assert {"latency_us", "dataset_size", "sstable_count", "result"} <= set(df.columns)
    assert "6 valid of 6 rows" in capsys.readouterr().out


def test_run_workload_cli_reports_bad_csv_without_traceback(tmp_path, capsys):
    import run_workload

    bad = _write(tmp_path, "seq,op\n1,PUT\n")
    code = run_workload.main([bad, "--db", str(tmp_path / "db")])
    assert code == 2
    err = capsys.readouterr().err
    assert "missing required column" in err and "Traceback" not in err


def test_generator_is_deterministic_and_valid(tmp_path):
    import generate_workload

    a, b = tmp_path / "a.csv", tmp_path / "b.csv"
    generate_workload.main(["--shape", "read-heavy", "--ops", "500", "--seed", "3", "--out", str(a)])
    generate_workload.main(["--shape", "read-heavy", "--ops", "500", "--seed", "3", "--out", str(b)])
    assert a.read_bytes() == b.read_bytes()
    w = load_workload(str(a))
    assert w.excluded_rows == 0 and len(w.df) == 500
    read_share = (w.df["op"] == "GET").mean()
    assert 0.8 < read_share < 0.95
