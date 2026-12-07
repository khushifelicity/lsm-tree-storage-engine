#!/usr/bin/env python3
"""Write-throughput benchmark (FR-12), mirroring LevelDB's db_bench "fill" runs.

Usage::

    python benchmark.py [--entries 100000] [--sync-entries 2000]
                        [--memtable-limit 1000] [--out results/benchmark.md]

Runs three benchmarks with 16-byte keys and 100-byte values (LevelDB's
defaults) in a fresh temporary directory each:

* ``fillseq``: keys written in ascending order, ``sync=False``,
* ``fillrandom``: keys written in random order, ``sync=False``,
* ``fillsync``: random order with ``sync=True`` (fsync on every write).

Write throughput = completed writes / elapsed seconds (time.perf_counter),
including any flushes the writes trigger. If ``plyvel`` is installed the same
runs are repeated against LevelDB on this machine; otherwise the report
compares against LevelDB's published db_bench numbers (see BASELINE).
"""
from __future__ import annotations

import argparse
import datetime as dt
import json
import os
import platform
import random
import shutil
import sys
import tempfile
import time

from lsm import LSMStore

KEY_BYTES, VALUE_BYTES = 16, 100

#: Published LevelDB 1.1 db_bench results (google/leveldb README,
#: "Performance"): 1,000,000 entries, 16-byte keys, 100-byte values,
#: 4 x Intel Core2 Quad Q6600 @ 2.40GHz, 2011.
BASELINE = {
    "source": "google/leveldb README, Performance section (LevelDB 1.1, 2011, "
              "Core2 Quad Q6600 2.4GHz, 1M entries, 16 B keys, 100 B values)",
    "micros_per_op": {"fillseq": 1.765, "fillrandom": 2.460, "fillsync": 268.409},
}


def _keys(n: int, order: str, seed: int):
    ids = list(range(n))
    if order == "random":
        random.Random(seed).shuffle(ids)
    return [f"{i:0{KEY_BYTES}d}" for i in ids]


def _value(seed: int) -> str:
    rng = random.Random(seed)
    return "".join(rng.choice("abcdefghijklmnopqrstuvwxyz0123456789") for _ in range(VALUE_BYTES))


def bench_lsm(keys, value, sync: bool, memtable_limit: int) -> float:
    d = tempfile.mkdtemp(prefix="lsm-bench-")
    try:
        with LSMStore(d, memtable_limit=memtable_limit, sync=sync) as db:
            t0 = time.perf_counter()
            for k in keys:
                db.put(k, value)
            elapsed = time.perf_counter() - t0
        return len(keys) / elapsed
    finally:
        shutil.rmtree(d, ignore_errors=True)


def bench_leveldb(keys, value, sync: bool):
    try:
        import plyvel  # type: ignore
    except ImportError:
        return None
    d = tempfile.mkdtemp(prefix="leveldb-bench-")
    try:
        db = plyvel.DB(d, create_if_missing=True)
        v = value.encode()
        t0 = time.perf_counter()
        for k in keys:
            db.put(k.encode(), v, sync=sync)
        elapsed = time.perf_counter() - t0
        db.close()
        return len(keys) / elapsed
    finally:
        shutil.rmtree(d, ignore_errors=True)


def machine_info() -> dict:
    cpu = platform.processor() or platform.machine()
    try:
        with open("/proc/cpuinfo", encoding="utf-8") as fh:
            for line in fh:
                if line.startswith("model name"):
                    cpu = line.split(":", 1)[1].strip()
                    break
    except OSError:
        pass
    return {
        "date": dt.datetime.now().isoformat(timespec="seconds"),
        "os": platform.platform(),
        "cpu": cpu,
        "cpu_count": os.cpu_count(),
        "python": platform.python_version(),
        "tempdir": tempfile.gettempdir(),
    }


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description="LSM write-throughput benchmark")
    ap.add_argument("--entries", type=int, default=100_000)
    ap.add_argument("--sync-entries", type=int, default=2_000)
    ap.add_argument("--memtable-limit", type=int, default=1000)
    ap.add_argument("--seed", type=int, default=301)
    ap.add_argument("--out", default="results/benchmark.md")
    args = ap.parse_args(argv)

    value = _value(args.seed)
    runs = [
        ("fillseq", _keys(args.entries, "seq", args.seed), False),
        ("fillrandom", _keys(args.entries, "random", args.seed), False),
        ("fillsync", _keys(args.sync_entries, "random", args.seed), True),
    ]
    rows = []
    for name, keys, sync in runs:
        lsm = bench_lsm(keys, value, sync, args.memtable_limit)
        local = bench_leveldb(keys, value, sync)
        published = 1e6 / BASELINE["micros_per_op"][name]
        baseline = local if local is not None else published
        rows.append({
            "benchmark": name, "entries": len(keys), "sync": sync,
            "lsm_writes_per_s": round(lsm), "leveldb_local_writes_per_s": round(local) if local else None,
            "leveldb_published_writes_per_s": round(published),
            "slowdown_vs_baseline": round(baseline / lsm, 1),
        })
        print(f"{name:<11} {len(keys):>7} writes  lsm {lsm:>10,.0f}/s  "
              f"baseline {baseline:>10,.0f}/s  ({baseline / lsm:.1f}x slower)")

    info = machine_info()
    have_local = rows[0]["leveldb_local_writes_per_s"] is not None
    lines = [
        "# Write throughput benchmark",
        "",
        f"Generated by `python benchmark.py` on {info['date']}.",
        "",
        "| Condition | Value |", "|---|---|",
        f"| Machine | {info['cpu']} ({info['cpu_count']} logical CPUs) |",
        f"| OS | {info['os']} |",
        f"| Python | {info['python']} |",
        f"| Key / value size | {KEY_BYTES} B / {VALUE_BYTES} B |",
        f"| memtable_limit | {args.memtable_limit} |",
        "| Sync mode | fillseq, fillrandom: `sync=False`; fillsync: `sync=True` (fsync per write) |",
        "| Workload | db_bench-style fills into an empty database, single thread |",
        f"| LevelDB baseline | {'plyvel on this machine' if have_local else BASELINE['source']} |",
        "",
        "| Benchmark | Writes | This engine (writes/s) | LevelDB (writes/s) | LevelDB time ÷ our time (×) |",
        "|---|---:|---:|---:|---:|",
    ]
    for r in rows:
        base = r["leveldb_local_writes_per_s"] or r["leveldb_published_writes_per_s"]
        lines.append(f"| {r['benchmark']} | {r['entries']:,} | {r['lsm_writes_per_s']:,} | "
                     f"{base:,} | {r['slowdown_vs_baseline']} |")
    lines += [
        "",
        "The last column is how many times faster LevelDB is; the PRD target "
        "(within an order of magnitude) means it must be 10 or less. Below 1 "
        "means this engine was faster.",
        "",
        "Caveats: fsync cost depends heavily on the disk (and on virtual machines "
        "may not reach stable storage at all), so `fillsync` numbers vary most "
        "between machines. The engine's write path is one buffered append of a "
        "short JSON line per put, so in-memory runs are fast; the real Python "
        "costs show up on reads and during flush and compaction.",
    ]
    if not have_local:
        lines += [
            "",
            "plyvel was not installed, so LevelDB was not run on this machine and the "
            "baseline is LevelDB's published 2011 result. That comparison is only "
            "indicative: install plyvel (`pip install plyvel`) and re-run to measure both "
            "on the same machine.",
        ]
    os.makedirs(os.path.dirname(os.path.abspath(args.out)), exist_ok=True)
    with open(args.out, "w", encoding="utf-8") as fh:
        fh.write("\n".join(lines) + "\n")
    with open(os.path.splitext(args.out)[0] + ".json", "w", encoding="utf-8") as fh:
        json.dump({"machine": info, "rows": rows, "baseline": BASELINE}, fh, indent=2)
        fh.write("\n")
    print(f"report: {args.out}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
