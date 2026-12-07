#!/usr/bin/env python3
"""Analyze a workload or run_workload.py results CSV.

Usage::

    python analyze.py results.csv --out ./plots [--window 10s] [--bucket-width 1000]

Writes to ``--out``:

* ``summary.json``: overall distribution (counts, %, read/write ratio),
  excluded-row count and the latency table,
* ``distribution.csv`` / ``distribution_by_window.csv``,
* ``latency_by_size.csv`` (results files only), ``hot_keys.csv``,
* ``op_distribution.png``, ``op_distribution_over_time.png``,
  ``latency_vs_dataset_size.png``.

A plain workload CSV (no ``latency_us`` column) still gets the distribution
outputs; the latency plot then explains that the runner must be used first.
"""
from __future__ import annotations

import argparse
import json
import os
import sys

from lsm import LSMError
from lsm_tools import analysis as A
from lsm_tools.workload import load_workload


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("csv", help="workload CSV or results CSV from run_workload.py")
    ap.add_argument("--out", default="plots", help="output directory (default: plots)")
    ap.add_argument("--window", default=None,
                    help="time window for per-window stats, e.g. 1s, 10s, 1min (default: auto)")
    ap.add_argument("--bucket-width", type=int, default=None,
                    help="dataset-size bucket width for latency (default: about 10 buckets)")
    args = ap.parse_args(argv)

    try:
        w = load_workload(args.csv)
    except LSMError as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 2
    print(f"input: {w.report()}")
    os.makedirs(args.out, exist_ok=True)
    out = lambda name: os.path.join(args.out, name)  # noqa: E731

    dist = A.distribution(w.df)
    window = args.window or A.pick_window(w.df)
    try:
        windows = A.distribution_by_window(w.df, window)
    except ValueError as exc:
        print(f"error: bad --window {args.window!r}: {exc}", file=sys.stderr)
        return 2
    lat = A.latency_by_size(w.df, bucket_width=args.bucket_width)
    hot = A.hot_keys(w.df)

    if not A.has_latency(w.df):
        reason = "No latency_us column: run run_workload.py first, then analyze its results CSV"
    elif dist["read_count"] == 0:
        reason = "No reads in this workload: latency plot not available (N/A)"
    else:
        reason = ""

    summary = {
        **{k: dist[k] for k in ("total_ops", "counts", "read_pct", "write_pct")},
        "percentages": dist["percentages"],
        "read_count": dist["read_count"],
        "write_count": dist["write_count"],
        "read_write_ratio": dist["read_write_ratio"],
        "rows_in_file": w.total_rows,
        "excluded_rows": w.excluded_rows,
        "first_invalid_row": (
            {"line": w.invalid[0].line, "reason": w.invalid[0].reason} if w.invalid else None
        ),
        "window": window,
        "latency_by_dataset_size": lat.to_dict(orient="records") if not lat.empty else A.NA,
    }
    with open(out("summary.json"), "w", encoding="utf-8") as fh:
        json.dump(summary, fh, indent=2, default=str)
        fh.write("\n")

    import pandas as pd
    pd.DataFrame([{"op": op, "count": dist["counts"][op], "pct": dist["percentages"][op]}
                  for op in A.OPS]).to_csv(out("distribution.csv"), index=False)
    windows.to_csv(out("distribution_by_window.csv"), index=False)
    if A.has_latency(w.df):
        lat.to_csv(out("latency_by_size.csv"), index=False)
    hot.to_csv(out("hot_keys.csv"), index=False)

    A.plot_distribution(dist, out("op_distribution.png"))
    A.plot_distribution_over_time(windows, out("op_distribution_over_time.png"))
    A.plot_latency(lat, out("latency_vs_dataset_size.png"), reason)

    print(json.dumps({k: summary[k] for k in
                      ("total_ops", "counts", "read_pct", "write_pct", "read_write_ratio")}, indent=2))
    if reason:
        print(f"note: {reason}")
    print(f"wrote tables and plots to {args.out}/")
    return 0


if __name__ == "__main__":
    sys.exit(main())
