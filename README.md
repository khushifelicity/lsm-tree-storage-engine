# lsm: a teaching-scale LSM-Tree key-value store

A from-scratch Log-Structured Merge-Tree storage engine in pure Python 3, built for the PRD *Custom Database Storage Engine (LSM-Tree)* (PST_AD_172). It favors **clarity and correctness over speed**: every component (memtable, write-ahead log, SSTables, manifest, compaction, recovery) is a few hundred lines you can read in one sitting, and every on-disk file is human-readable JSON.

The engine (`lsm/`) uses only the standard library. The workload runner and analysis (`lsm_tools/`, `run_workload.py`, `analyze.py`) use pandas and matplotlib.

## Status

| PRD item | State | Where |
|---|---|---|
| Memtable put / get / delete (tombstones) | Done | `lsm/store.py` |
| Write-ahead log, crash replay | Done | `lsm/wal.py` |
| Flush to sorted JSON SSTables | Done | `lsm/sstable.py` |
| Read path, newest to oldest | Done | `LSMStore.get` |
| Compaction (drops overwritten values and tombstones) | Done | `LSMStore.compact` |
| Manifest for atomic flush / compaction | Done | `lsm/manifest.py` |
| Directory lock, stray temp / orphan file cleanup | Done | `lsm/store.py`, `lsm/_io.py` |
| Range scan | Done | `LSMStore.scan` |
| SIGKILL crash-recovery test | Done | `tests/test_crash_recovery.py` |
| Randomized comparison against a plain dict | Done | `tests/test_compaction.py`, `tests/test_store.py`, `tests/test_scan.py` |
| Workload CSV ingestion and validation | Done | `lsm_tools/workload.py` |
| Workload runner | Done | `run_workload.py` |
| Read/write distributions and latency plots | Done | `analyze.py` |
| Hot-key analysis | Done | `hot_keys.csv` from `analyze.py` |
| Throughput benchmark vs. LevelDB | Done | `benchmark.py`, `results/benchmark.md` |
| Command-line shell | Done | `lsm_shell.py` |
| Bloom filters, leveled compaction, checksums, amplification metrics | Not done | see [Limitations](#known-limitations-and-future-work) |

## Quick start

```bash
pip install -r requirements.txt        # pytest, pandas, matplotlib
python -m pytest                       # whole suite (about 10 s)
./reproduce.sh                         # regenerate every result and plot
```

Use `python -m pytest` (not bare `pytest`) so the repo root is on `sys.path`.

### As a library

```python
from lsm import LSMStore

with LSMStore("./mydb", memtable_limit=1000, sync=True) as db:
    db.put("user:1", "ada")
    db.put("user:2", "grace")
    print(db.get("user:1"))           # ada
    db.delete("user:2")
    print(db.get("user:2"))           # None
    print(db.scan("user:", "user;"))  # [('user:1', 'ada')]
    db.flush()                        # memtable -> new SSTable
    db.compact()                      # merge all SSTables into one
```

### Interactive shell

```text
$ python lsm_shell.py --db ./mydb
lsm> put user:1 ada lovelace
OK
lsm> get user:1
ada lovelace
lsm> flush
OK (1 SSTables)
lsm> scan
user:1 = ada lovelace
(1 keys)
lsm> quit
```

Commands: `put`, `get`, `delete`, `scan [start] [end]`, `flush`, `compact`, `stats`, `help`, `quit`.

### Web demo

A browser demo lives in `public/` (the page) and `api/engine.py` (a small stdlib-only API around `LSMStore`). It shows the memtable, WAL, SSTables and manifest after every command, plus the workload plots and benchmark table.

```bash
python3 serve_web_demo.py        # open http://localhost:8000
```

It also deploys to Vercel as is (`npx vercel --prod`, or import the repo at vercel.com/new). Serverless functions have no permanent disk, so the API is stateless: the browser keeps the database files and sends them with each request, and the function rebuilds the store in a temporary folder (manifest load + WAL replay, the normal recovery path), runs one command and returns the updated files. `.vercelignore` keeps pandas and matplotlib out of the deployment.

### Workload runner and analysis

```bash
python run_workload.py workloads/sample.csv --db ./data --out results.csv
python analyze.py results.csv --out ./plots
```

`run_workload.py` replays the CSV and adds `latency_us`, `dataset_size`, `sstable_count` and `result` columns. `analyze.py` writes `summary.json`, CSV tables and three PNG plots. It also accepts a plain workload CSV, in which case it produces the distributions and explains on the latency plot that the runner has to be run first.

On the PRD sample, replaying gives `get("user:1001") == "alice_v2"` and `get("user:1002") is None`, and the summary is:

```json
{ "total_ops": 6, "counts": {"GET": 2, "PUT": 3, "DELETE": 1}, "read_pct": 33.3, "write_pct": 66.7 }
```

Generate other workloads with `python generate_workload.py --shape {write-heavy,mixed,read-heavy} --ops 20000 --seed 42 --out w.csv`. All keys and values are synthetic.

## Architecture

```
                         WRITE PATH                                  READ PATH
 put(k, v) / delete(k)                                      get(k)
        │                                                     │
        ▼                                                     ▼
 1. validate key ──► 2. append JSON line to wal.log     1. memtable (dict) ── hit? ──► return
                        (flush; fsync if sync=True)           │ miss                (None if tombstone)
                              │                               ▼
                              ▼                        2. SSTables, newest ─► oldest
                     3. memtable[k] = v (None = tombstone)    (skip file if k outside min/max,
                              │                                binary search inside)
                 memtable_limit reached?                      │ first match wins
                              │ yes                           ▼
                              ▼                        3. not found ──► None
               FLUSH: sorted SSTable (tmp + fsync + rename)
                      ─► manifest.json (tmp + fsync + rename)
                      ─► truncate wal.log ─► clear memtable

               COMPACT: merge all SSTables, newest value per key, drop tombstones
                      ─► new SSTable (tmp + fsync + rename)
                      ─► manifest lists only the new file
                      ─► delete old SSTables
```

**Recovery on open:** take the directory lock, delete stray `*.tmp` files, load and validate the manifest and every live SSTable, delete SSTables the manifest does not list (leftovers from a crash mid-flush or mid-compaction), then replay WAL records with `seq > last_flushed_seq` into the memtable. A partial final WAL line (crash mid-append) is ignored and trimmed; corruption anywhere else raises `CorruptFileError`.

### Why each crash window is safe

| Crash happens… | On restart |
|---|---|
| mid WAL append | partial last line ignored; every acknowledged write was already fully appended |
| after SSTable rename, before manifest update (flush) | SSTable is an orphan and is deleted; the WAL still holds the data |
| after manifest update, before WAL truncate | WAL records with `seq <= last_flushed_seq` are skipped, so nothing is applied twice |
| after merged SSTable rename, before manifest update (compaction) | merged file is an orphan and is deleted; old files are still live |
| after manifest update, before old files deleted (compaction) | old files are orphans and are deleted |

If `manifest.json` is missing while SSTables beyond the first flush exist, opening fails with `CorruptFileError` rather than deleting data.

## File formats

All files live in the database directory.

**`wal.log`**: one JSON object per line, appended before the memtable is touched.

```json
{"seq": 1, "op": "PUT", "key": "user:1", "value": "ada"}
{"seq": 2, "op": "DELETE", "key": "user:1", "value": null}
```

**`sst_000001.json`**: immutable, sorted, validated on load (structure, strict sort order, `min_key`/`max_key`, `entry_count`). `null` is a tombstone.

```json
{
  "file_id": 1,
  "min_key": "user:1",
  "max_key": "user:2",
  "entry_count": 2,
  "entries": [["user:1", "ada"], ["user:2", null]]
}
```

**`manifest.json`**: the list of live SSTables, oldest first.

```json
{ "live_files": ["sst_000003.json", "sst_000004.json"], "next_file_id": 5, "last_flushed_seq": 2000 }
```

**`LOCK`**: held with `flock` (POSIX) or `msvcrt.locking` (Windows) while the store is open.

## Public API

| Interface | Behavior |
|---|---|
| `LSMStore(path, memtable_limit=1000, sync=True)` | Open or create a database directory and run recovery. |
| `put(key, value)` | Durably store or overwrite. `value` must be a `str`. Returns after the WAL append (and fsync when `sync=True`). |
| `get(key)` | Newest value, or `None` if missing or deleted. |
| `delete(key)` | Write a tombstone. Succeeds for keys that do not exist. |
| `scan(start=None, end=None)` | Sorted live `(key, value)` pairs with `start <= key < end`; `None` = unbounded. |
| `flush()` | Force the memtable to a new SSTable. No-op when empty. |
| `compact()` | Merge all SSTables into one. No-op with no SSTables. |
| `sstable_count` | Number of live SSTables. |
| `close()` | Close the WAL and release the lock. Idempotent; also used by `with`. |

| Script | Purpose |
|---|---|
| `python run_workload.py workload.csv --db ./data [--out results.csv] [--memtable-limit N] [--no-sync]` | Replay a CSV and record latency per operation |
| `python analyze.py results.csv --out ./plots [--window 10s] [--bucket-width N]` | Distributions, latency table and plots |
| `python generate_workload.py --shape mixed --ops 20000 --seed 42 --out w.csv` | Synthetic workload generator |
| `python benchmark.py` | Write-throughput report |
| `python lsm_shell.py --db ./data` | Interactive shell |
| `./reproduce.sh` | Rebuild everything under `results/` |

**Limits:** keys are non-empty strings of at most 1024 UTF-8 bytes. Values are any `str`; there is no hard size limit, but each SSTable is loaded into memory whole, so keep values small (the benchmarks use 100 bytes).

**Errors** (all subclass `LSMError`):

| Exception | Meaning |
|---|---|
| `InvalidKeyError` | Key is empty, not a string, or over 1024 bytes |
| `CorruptFileError` | A WAL, SSTable or manifest fails validation; `.filename` names the file |
| `DatabaseLockedError` | Another process has the directory open |
| `WorkloadFormatError` | Workload CSV missing, empty or missing required columns |
| `StorageIOError` | A write, fsync, rename or delete failed |

Invalid workload *rows* (unknown op, empty or oversized key, PUT without value, bad `seq` or timestamp) are excluded, counted and reported with the first bad line number; they are never treated as valid.

## Metric dictionary

| Metric | Formula | Where |
|---|---|---|
| Read count | number of `GET` rows | `summary.json` → `read_count` |
| Write count | number of `PUT` + `DELETE` rows | `write_count` |
| Read / write ratio | read count ÷ write count (`N/A` if no writes) | `read_write_ratio` |
| Operation distribution | 100 × ops of a type ÷ total ops, overall and per time window (`N/A` if empty) | `distribution.csv`, `distribution_by_window.csv` |
| Dataset size | distinct live keys just before the operation runs | `dataset_size` column |
| Query response time | wall-clock `time.perf_counter()` around one `get()`, in µs | `latency_us` column |
| p50 / p95 latency | 50th / 95th percentile of GET `latency_us` per fixed-width `dataset_size` bucket (about 10 buckets by default) | `latency_by_size.csv` |
| Write throughput | completed writes ÷ elapsed seconds | `benchmark.py`, `run_workload.py` |
| Recovery rate | acknowledged writes present after restart ÷ acknowledged writes | `tests/test_crash_recovery.py` |

Time windows are picked automatically (the smallest of 1s, 5s, 10s, 30s, 1min, … giving at most 20 windows) or set with `--window`. The runner does 50 warm-up `get()` calls before timing.

## Results

All numbers below come from `./reproduce.sh` (20,000-op seeded workloads, `memtable_limit=200`, `sync=False`) on a 4-vCPU Intel Xeon @ 2.30 GHz, Linux, Python 3.13. Latency numbers will differ on other machines; the shape of the curves should not.

### Operation mix (mixed workload)

![Operation mix](results/mixed/plots/op_distribution.png)

![Operation mix over time](results/mixed/plots/op_distribution_over_time.png)

### get() latency vs. dataset size

![Latency vs dataset size](results/mixed/plots/latency_vs_dataset_size.png)

| Workload | Keys at end | Avg SSTables, last bucket | p50 first → last bucket | p95 first → last bucket |
|---|---:|---:|---|---|
| write-heavy (10% reads) | ~10,000 | 85 | 1.0 → 6.5 µs | 2.4 → 20.9 µs |
| mixed (50% reads) | ~6,000 | 46 | 0.8 → 3.9 µs | 1.8 → 9.2 µs |
| read-heavy (90% reads) | ~1,200 | 8 | 0.3 → 1.1 µs | 0.6 → 2.1 µs |

**Reading the curve:** latency grows roughly linearly with the number of SSTables, not with the number of keys. Each miss in the memtable checks every SSTable newest to oldest; the `min_key`/`max_key` check rarely skips a file because new keys are spread across the whole range, and misses (10% of reads) have to search every file. Running `compact()` collapses the files back to one and resets the curve. A per-file Bloom filter would let most of those lookups skip a file without a binary search.

Per-workload tables and plots: `results/<workload>/plots/`.

### Crash recovery

`tests/test_crash_recovery.py` starts a writer process that runs a seeded put/delete/flush/compact stream with `sync=True`, kills it with `SIGKILL` at a random time, reopens the store and checks every acknowledged write against a dict model. A run of 200 trials (`LSM_CRASH_TRIALS=200 python -m pytest tests/test_crash_recovery.py`) passed with **100% recovery** of acknowledged writes. Each failure message includes the seed, so any failure can be replayed.

### Write throughput

See [`results/benchmark.md`](results/benchmark.md) for the full report with machine, Python version, key/value size, sync mode and baseline. Summary (16 B keys, 100 B values):

| Benchmark | This engine | LevelDB (published) | LevelDB ÷ ours |
|---|---:|---:|---:|
| fillseq (`sync=False`) | ~258,000 writes/s | 566,572 | 2.2× |
| fillrandom (`sync=False`) | ~256,000 writes/s | 406,504 | 1.6× |
| fillsync (`sync=True`) | ~6,500 writes/s | 3,726 | 0.6× |

That is within the PRD's 10× target. **Caveat:** `plyvel` could not be built on the benchmark machine, so the LevelDB column is LevelDB's own published db_bench result (LevelDB 1.1, Core2 Quad Q6600, 2011), not a same-machine run. Install `plyvel` and re-run `python benchmark.py` to measure both on one machine; the script picks it up automatically. fsync speed depends heavily on the disk and is often not truly durable on virtual machines.

## Durability notes and trade-offs

- `sync=True` fsyncs the WAL on every write: safe but slow. `sync=False` only flushes to the OS, which survives a process crash (`SIGKILL`) but can lose recent writes on power loss.
- Files are never modified in place. SSTables and the manifest are written to a temp file, fsynced, renamed, and the directory is fsynced.
- The WAL is truncated only after the SSTable and manifest covering it are durable; old SSTables are deleted only after the compacted file is durable and listed.
- If a WAL append fails, the file is rolled back and the memtable is left untouched. If the rollback itself fails, the WAL refuses further writes.
- **Write vs. read vs. space:** writes are a single sequential append, so they are fast. The cost moves to reads (more SSTables to check) and space (old versions and tombstones stay on disk) until compaction, which rewrites everything.

## Known limitations and future work

- Compaction is manual and merges *every* file (full compaction). Leveled or size-tiered strategies are not implemented.
- No Bloom filters or sparse index: each SSTable is loaded fully into memory and binary-searched.
- No checksums on WAL records or SSTables; corruption is caught only by JSON and structure validation.
- No write- or read-amplification metrics.
- Single process, single thread; no transactions, networking or authentication (out of scope by design).
- The SIGKILL test needs POSIX signals, so it is skipped on Windows.
- The LevelDB comparison uses published numbers unless `plyvel` is installed.

## Project layout

```
lsm/                  engine (standard library only)
  store.py            LSMStore: memtable, read path, flush, compact, scan, recovery
  wal.py              write-ahead log
  sstable.py          SSTable writer / reader / validator
  manifest.py         live-file list and flush watermark
  _io.py              atomic write, directory fsync, temp-file cleanup
  errors.py           exception types
lsm_tools/            workload loading, replay and analysis (pandas, matplotlib)
run_workload.py       workload runner CLI
analyze.py            analysis CLI
generate_workload.py  synthetic workload generator
benchmark.py          write-throughput benchmark
lsm_shell.py          interactive shell
api/engine.py         web demo API (Vercel Python function)
public/               web demo page, plots and benchmark data
serve_web_demo.py     run the web demo locally
vercel.json           Vercel function settings
reproduce.sh          rebuild results/
workloads/            PRD sample + seeded 20k-op workloads
results/              committed tables, plots and benchmark report
tests/                pytest suite
```

## License

MIT. See `LICENSE`.
