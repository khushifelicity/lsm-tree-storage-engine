#!/usr/bin/env python3
"""Generate a synthetic key-value workload CSV (no real personal data).

Usage::

    python generate_workload.py --shape mixed --ops 20000 --seed 42 \
        --out workloads/mixed.csv

Shapes set the share of GET operations: ``write-heavy`` (10% reads),
``mixed`` (50%), ``read-heavy`` (90%). Of the writes, about 10% are DELETEs
and the rest are PUTs; 70% of PUTs create a new key so the dataset grows over
the run, which is what the latency-vs-dataset-size plot needs. 90% of GETs ask
for a live key and 10% for a key that was never written (a miss, which must
search every SSTable). One operation is stamped per 10 ms, so time-window
analysis has data to group.
"""
from __future__ import annotations

import argparse
import csv
import datetime as dt
import random
import sys

SHAPES = {"write-heavy": 0.10, "mixed": 0.50, "read-heavy": 0.90}


def generate(shape: str, ops: int, seed: int):
    """Yield workload rows as dicts (deterministic for a given seed)."""
    rng = random.Random(seed)
    read_share = SHAPES[shape]
    live: list = []
    live_pos: dict = {}
    next_id = 0
    t = dt.datetime(2026, 10, 1, 10, 0, 0)
    step = dt.timedelta(milliseconds=10)

    def add(key):
        live_pos[key] = len(live)
        live.append(key)

    def remove(key):
        i = live_pos.pop(key)
        last = live.pop()
        if last != key:
            live[i] = last
            live_pos[last] = i

    for seq in range(1, ops + 1):
        r = rng.random()
        if live and r < read_share:
            op = "GET"
            if rng.random() < 0.9:
                key = rng.choice(live)
            else:
                key = f"user:miss:{rng.randrange(10**6):06d}"
            value = ""
        elif live and rng.random() < 0.10:
            op, key, value = "DELETE", rng.choice(live), ""
            remove(key)
        else:
            op = "PUT"
            if not live or rng.random() < 0.7:
                key = f"user:{next_id:07d}"
                next_id += 1
                add(key)
            else:
                key = rng.choice(live)
            value = f"val_{seq}_{rng.getrandbits(32):08x}"
        yield {
            "seq": seq, "op": op, "key": key, "value": value,
            "timestamp": (t + step * seq).isoformat(timespec="milliseconds"),
        }


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description="Generate a synthetic workload CSV.")
    ap.add_argument("--shape", choices=sorted(SHAPES), default="mixed")
    ap.add_argument("--ops", type=int, default=20000)
    ap.add_argument("--seed", type=int, default=42)
    ap.add_argument("--out", default="-", help="output path, or - for stdout")
    args = ap.parse_args(argv)
    if args.ops < 1:
        ap.error("--ops must be >= 1")

    fh = sys.stdout if args.out == "-" else open(args.out, "w", newline="", encoding="utf-8")
    try:
        w = csv.DictWriter(fh, fieldnames=["seq", "op", "key", "value", "timestamp"])
        w.writeheader()
        for row in generate(args.shape, args.ops, args.seed):
            w.writerow(row)
    finally:
        if fh is not sys.stdout:
            fh.close()
    return 0


if __name__ == "__main__":
    sys.exit(main())
