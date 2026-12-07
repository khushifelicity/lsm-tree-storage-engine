#!/usr/bin/env python3
"""Replay a workload CSV against the LSM store and record per-op latency.

Usage::

    python run_workload.py workload.csv --db ./data [--out results.csv]
                           [--memtable-limit 1000] [--no-sync]

Writes the workload rows plus ``latency_us``, ``dataset_size``,
``sstable_count`` and ``result`` columns to ``--out``. Invalid rows are
excluded and reported. Exit code 2 means the workload or database could not
be used; no stack trace is printed for those expected errors.
"""
from __future__ import annotations

import argparse
import os
import sys

from lsm import LSMError
from lsm_tools.runner import replay
from lsm_tools.workload import load_workload


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("workload", help="workload CSV (seq,op,key,value[,timestamp])")
    ap.add_argument("--db", required=True, help="database directory (created if missing)")
    ap.add_argument("--out", default="results.csv", help="result CSV path (default: results.csv)")
    ap.add_argument("--memtable-limit", type=int, default=1000)
    ap.add_argument("--no-sync", action="store_true",
                    help="do not fsync every write (faster, less durable)")
    args = ap.parse_args(argv)

    try:
        workload = load_workload(args.workload)
        print(f"workload: {workload.report()}")
        for bad in workload.invalid[:5]:
            print(f"  excluded line {bad.line}: {bad.reason}")
        if workload.excluded_rows > 5:
            print(f"  ... and {workload.excluded_rows - 5} more")

        results, summary = replay(
            workload.df, args.db,
            memtable_limit=args.memtable_limit, sync=not args.no_sync,
        )
    except (LSMError, ValueError) as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 2

    out_dir = os.path.dirname(os.path.abspath(args.out))
    os.makedirs(out_dir, exist_ok=True)
    results.to_csv(args.out, index=False)

    print(f"replayed {summary.ops} ops ({summary.reads} reads, {summary.writes} writes) "
          f"in {summary.elapsed_s:.3f}s")
    print(f"write throughput: {summary.writes_per_sec:,.0f} writes/s "
          f"(sync={'off' if args.no_sync else 'on'})")
    print(f"results: {args.out}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
