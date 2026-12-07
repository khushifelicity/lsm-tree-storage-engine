"""Replay a validated workload against an LSMStore and time every operation.

Adds three measured columns to the workload (PRD Section 8 and Rule 7):

* ``latency_us``: wall-clock time of the single engine call, measured with
  :func:`time.perf_counter`, in microseconds,
* ``dataset_size``: number of distinct live keys *at the time of* the
  operation (before it runs),
* ``result``: the value ``get()`` returned (empty for writes and misses).

``sstable_count`` is recorded too, since it explains why reads slow down.
"""
from __future__ import annotations

import time
from dataclasses import dataclass

import pandas as pd

from lsm import LSMStore


@dataclass
class RunSummary:
    ops: int
    reads: int
    writes: int
    elapsed_s: float
    write_elapsed_s: float

    @property
    def writes_per_sec(self) -> float:
        return self.writes / self.write_elapsed_s if self.write_elapsed_s else 0.0


def replay(
    df: pd.DataFrame,
    db_path: str,
    memtable_limit: int = 1000,
    sync: bool = True,
    warmup_gets: int = 50,
) -> "tuple[pd.DataFrame, RunSummary]":
    """Replay ``df`` (from :func:`load_workload`) and return (results, summary)."""
    latencies, sizes, results, sst_counts = [], [], [], []
    write_time = 0.0
    perf = time.perf_counter

    with LSMStore(db_path, memtable_limit=memtable_limit, sync=sync) as db:
        # Start from whatever the directory already holds.
        live = {k for k, _ in db.scan()}

        # Warm up the read path so the first timed get() is not an outlier.
        for _ in range(warmup_gets):
            db.get("__warmup__")

        started = perf()
        for op, key, value in zip(df["op"], df["key"], df["value"]):
            sizes.append(len(live))
            sst_counts.append(db.sstable_count)
            if op == "GET":
                t0 = perf()
                got = db.get(key)
                dt = perf() - t0
                results.append("" if got is None else got)
            elif op == "PUT":
                t0 = perf()
                db.put(key, value)
                dt = perf() - t0
                write_time += dt
                live.add(key)
                results.append("")
            else:  # DELETE
                t0 = perf()
                db.delete(key)
                dt = perf() - t0
                write_time += dt
                live.discard(key)
                results.append("")
            latencies.append(dt * 1e6)
        elapsed = perf() - started

    out = df.copy()
    out["latency_us"] = [round(x, 3) for x in latencies]
    out["dataset_size"] = sizes
    out["sstable_count"] = sst_counts
    out["result"] = results
    reads = int((df["op"] == "GET").sum())
    summary = RunSummary(
        ops=len(df),
        reads=reads,
        writes=len(df) - reads,
        elapsed_s=elapsed,
        write_elapsed_s=write_time,
    )
    return out, summary
