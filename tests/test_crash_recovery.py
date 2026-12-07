"""Hard-kill crash recovery test (FR-06, PRD Section 15 evidence).

A child process opens the store with ``sync=True`` and runs a seeded,
deterministic stream of put/delete/flush/compact operations, printing the
operation index *after* each call returns (i.e. after it is acknowledged).
The parent kills the child with SIGKILL at a random moment, reopens the
store and checks that every acknowledged write is present.

The single in-flight operation at kill time may or may not have reached the
WAL, so for its key both the "before" and "after" value are accepted.

Run more iterations with ``LSM_CRASH_TRIALS=200 pytest tests/test_crash_recovery.py``.
Every trial's seed is printed on failure so it can be replayed.
"""
from __future__ import annotations

import os
import random
import signal
import subprocess
import sys
import time

import pytest

from lsm import LSMStore

REPO_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
TRIALS = int(os.environ.get("LSM_CRASH_TRIALS", "25"))
KEYS = 60

pytestmark = pytest.mark.skipif(
    not hasattr(signal, "SIGKILL"), reason="SIGKILL is POSIX only"
)

WRITER = r"""
import random, sys
sys.path.insert(0, sys.argv[1])
from lsm import LSMStore
sys.path.insert(0, sys.argv[2])
from test_crash_recovery import generate_op

seed, db_dir, limit = int(sys.argv[3]), sys.argv[4], int(sys.argv[5])
rng = random.Random(seed)
db = LSMStore(db_dir, memtable_limit=limit, sync=True)
i = 0
while True:
    op, key, value = generate_op(rng, i)
    if op == "put":
        db.put(key, value)
    elif op == "delete":
        db.delete(key)
    elif op == "flush":
        db.flush()
    else:
        db.compact()
    print(i, flush=True)  # acknowledged
    i += 1
"""


def generate_op(rng: random.Random, i: int):
    """Deterministic op stream shared by the writer and the checker."""
    r = rng.random()
    key = f"k{rng.randrange(KEYS):03d}"
    if r < 0.70:
        return "put", key, f"v{i}"
    if r < 0.92:
        return "delete", key, None
    if r < 0.97:
        return "flush", None, None
    return "compact", None, None


def _apply(model: dict, op) -> None:
    kind, key, value = op
    if kind == "put":
        model[key] = value
    elif kind == "delete":
        model.pop(key, None)


@pytest.mark.parametrize("trial", range(TRIALS))
def test_sigkill_mid_write_loses_no_acknowledged_write(tmp_path, trial):
    seed = random.SystemRandom().randrange(2**32)
    rng = random.Random(seed)
    limit = rng.choice([3, 17, 100, 1000])
    kill_after = rng.uniform(0.1, 0.6)

    proc = subprocess.Popen(
        [sys.executable, "-c", WRITER, REPO_ROOT, os.path.join(REPO_ROOT, "tests"),
         str(seed), str(tmp_path), str(limit)],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    time.sleep(kill_after)
    proc.send_signal(signal.SIGKILL)
    out, err = proc.communicate()
    assert proc.returncode == -signal.SIGKILL, f"writer died on its own:\n{err}"
    acked = len(out.split())

    # Rebuild the expected state from the same deterministic op stream.
    ops_rng = random.Random(seed)
    ops = [generate_op(ops_rng, i) for i in range(acked + 1)]
    model: dict = {}
    for op in ops[:acked]:
        _apply(model, op)
    in_flight = ops[acked]
    model_if_done = dict(model)
    _apply(model_if_done, in_flight)

    ctx = f"seed={seed} limit={limit} acked={acked}"
    with LSMStore(tmp_path, memtable_limit=limit, sync=True) as db:
        for k in (f"k{n:03d}" for n in range(KEYS)):
            got = db.get(k)
            assert got in (model.get(k), model_if_done.get(k)), (
                f"{ctx}: key {k} = {got!r}, expected {model.get(k)!r}"
            )
        # A store that recovered must keep working.
        db.put("after-crash", "ok")
        db.compact()
        assert db.get("after-crash") == "ok"
    assert not [n for n in os.listdir(tmp_path) if n.endswith(".tmp")]
