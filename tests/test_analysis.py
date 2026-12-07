"""Analysis module tests (FR-08, FR-09, Rule 6 zero-denominator cases)."""
from __future__ import annotations

import json
import os

import pytest

pd = pytest.importorskip("pandas")
pytest.importorskip("matplotlib")

from lsm_tools import analysis as A  # noqa: E402
from lsm_tools.workload import load_workload  # noqa: E402

REPO_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
SAMPLE = os.path.join(REPO_ROOT, "workloads", "sample.csv")


def _df(rows, **extra):
    df = pd.DataFrame(rows, columns=["op", "key"])
    for k, v in extra.items():
        df[k] = v
    return df


def test_sample_distribution_matches_prd_example():
    dist = A.distribution(load_workload(SAMPLE).df)
    assert dist["total_ops"] == 6
    assert dist["counts"] == {"GET": 2, "PUT": 3, "DELETE": 1}
    assert dist["read_pct"] == 33.3
    assert dist["write_pct"] == 66.7
    assert dist["read_write_ratio"] == 0.5


def test_empty_workload_reports_na():
    dist = A.distribution(_df([]))
    assert dist["total_ops"] == 0
    assert dist["read_pct"] == A.NA and dist["write_pct"] == A.NA
    assert dist["read_write_ratio"] == A.NA
    assert dist["percentages"]["GET"] == A.NA


def test_read_only_workload_ratio_is_na():
    dist = A.distribution(_df([("GET", "a"), ("GET", "b")]))
    assert dist["read_pct"] == 100.0
    assert dist["read_write_ratio"] == A.NA


def test_distribution_by_window_counts_each_window():
    w = load_workload(SAMPLE).df
    win = A.distribution_by_window(w, "2s")
    assert list(win["total"]) == [2, 2, 2]
    assert list(win["GET"]) == [0, 1, 1]
    assert list(win["read_pct"]) == [0.0, 50.0, 50.0]


def test_distribution_by_window_without_timestamps_is_empty():
    assert A.distribution_by_window(_df([("GET", "a")])).empty


def test_latency_buckets_and_percentiles():
    rows = [("GET", "k")] * 10 + [("PUT", "k")]
    df = _df(rows,
             latency_us=list(range(1, 11)) + [999.0],
             dataset_size=[0, 1, 2, 3, 4, 10, 11, 12, 13, 14, 5])
    lat = A.latency_by_size(df, bucket_width=10)
    assert list(lat["bucket_start"]) == [0, 10]
    assert list(lat["reads"]) == [5, 5]
    assert list(lat["p50_us"]) == [3.0, 8.0]  # PUT latency (999) ignored
    assert lat["p95_us"].iloc[0] == pytest.approx(4.8)


def test_latency_without_reads_or_columns_is_empty():
    assert A.latency_by_size(_df([("PUT", "a")], latency_us=[1.0], dataset_size=[0])).empty
    assert A.latency_by_size(_df([("GET", "a")])).empty


def test_nice_bucket_width():
    assert A._nice_width(9, 10) == 1
    assert A._nice_width(5999, 10) == 1000
    assert A._nice_width(1234, 10) == 200


def test_hot_keys():
    hot = A.hot_keys(_df([("GET", "a"), ("GET", "a"), ("GET", "b"), ("PUT", "c")]))
    reads = hot[hot["kind"] == "read"]
    assert list(reads["key"]) == ["a", "b"] and list(reads["count"]) == [2, 1]
    assert list(hot[hot["kind"] == "write"]["key"]) == ["c"]


def test_analyze_cli_end_to_end(tmp_path):
    import analyze
    import run_workload

    results = tmp_path / "results.csv"
    assert run_workload.main([SAMPLE, "--db", str(tmp_path / "db"),
                              "--out", str(results), "--no-sync"]) == 0
    out = tmp_path / "plots"
    assert analyze.main([str(results), "--out", str(out)]) == 0
    for name in ["summary.json", "distribution.csv", "distribution_by_window.csv",
                 "latency_by_size.csv", "hot_keys.csv", "op_distribution.png",
                 "op_distribution_over_time.png", "latency_vs_dataset_size.png"]:
        assert (out / name).stat().st_size > 0, name
    summary = json.loads((out / "summary.json").read_text())
    assert summary["counts"] == {"GET": 2, "PUT": 3, "DELETE": 1}
    assert summary["excluded_rows"] == 0


def test_analyze_cli_handles_empty_and_bad_input(tmp_path, capsys):
    import analyze

    empty = tmp_path / "empty.csv"
    empty.write_text("seq,op,key,value\n", encoding="utf-8")
    assert analyze.main([str(empty), "--out", str(tmp_path / "p")]) == 0
    assert json.loads((tmp_path / "p" / "summary.json").read_text())["read_pct"] == "N/A"

    bad = tmp_path / "bad.csv"
    bad.write_text("op,key\nGET,a\n", encoding="utf-8")
    assert analyze.main([str(bad), "--out", str(tmp_path / "q")]) == 2
    assert "missing required column" in capsys.readouterr().err


def test_benchmark_script_writes_report(tmp_path):
    import benchmark

    out = tmp_path / "bench.md"
    assert benchmark.main(["--entries", "300", "--sync-entries", "20",
                           "--memtable-limit", "50", "--out", str(out)]) == 0
    text = out.read_text()
    assert "fillrandom" in text and "Python" in text
    data = json.loads((tmp_path / "bench.json").read_text())
    assert [r["benchmark"] for r in data["rows"]] == ["fillseq", "fillrandom", "fillsync"]
    assert all(r["lsm_writes_per_s"] > 0 for r in data["rows"])
