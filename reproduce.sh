#!/usr/bin/env bash
# Rebuild every committed result and plot from scratch.
#   ./reproduce.sh            -> results/<workload>/{results.csv,plots/...}
# Uses fixed seeds, so the workloads are identical on every machine; latency
# numbers depend on the machine and are expected to vary.
set -euo pipefail
cd "$(dirname "$0")"
PY=${PYTHON:-python3}
LIMIT=${MEMTABLE_LIMIT:-200}   # small memtable -> many SSTables -> visible read slowdown

for shape in write-heavy mixed read-heavy; do
  "$PY" generate_workload.py --shape "$shape" --ops 20000 --seed 42 --out "workloads/$shape.csv"
done

for name in sample write-heavy mixed read-heavy; do
  dir="results/$name"
  rm -rf "$dir/db"
  mkdir -p "$dir"
  "$PY" run_workload.py "workloads/$name.csv" --db "$dir/db" --out "$dir/results.csv" \
        --memtable-limit "$LIMIT" --no-sync
  "$PY" analyze.py "$dir/results.csv" --out "$dir/plots"
  rm -rf "$dir/db"
done
