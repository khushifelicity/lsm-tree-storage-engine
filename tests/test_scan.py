"""Range scan tests (FR-11): sorted, de-duplicated, tombstone-aware."""
from __future__ import annotations

import random

import pytest

from lsm import InvalidKeyError, LSMStore


def test_scan_empty_db_returns_empty_list(tmp_path):
    with LSMStore(tmp_path, sync=False) as db:
        assert db.scan() == []
        assert db.scan("a", "z") == []


def test_scan_is_start_inclusive_end_exclusive(tmp_path):
    with LSMStore(tmp_path, sync=False) as db:
        for k in ["a", "b", "c", "d"]:
            db.put(k, k.upper())
        assert db.scan("b", "d") == [("b", "B"), ("c", "C")]
        assert db.scan("b") == [("b", "B"), ("c", "C"), ("d", "D")]
        assert db.scan(None, "b") == [("a", "A")]
        assert db.scan("c", "c") == []
        assert db.scan("d", "a") == []


def test_scan_merges_layers_newest_wins_and_hides_deletes(tmp_path):
    with LSMStore(tmp_path, memtable_limit=100, sync=False) as db:
        db.put("user:1", "old")
        db.put("user:2", "keep")
        db.put("user:3", "gone")
        db.flush()                      # sst_000001
        db.put("user:1", "mid")
        db.delete("user:3")
        db.flush()                      # sst_000002
        db.put("user:1", "new")         # memtable
        db.put("user:4", "fresh")
        db.delete("user:2")

        assert db.scan("user:", "user;") == [
            ("user:1", "new"),
            ("user:4", "fresh"),
        ]


def test_scan_rejects_invalid_bounds(tmp_path):
    with LSMStore(tmp_path, sync=False) as db:
        with pytest.raises(InvalidKeyError):
            db.scan("", "z")
        with pytest.raises(InvalidKeyError):
            db.scan("a", 5)


def test_scan_matches_sorted_dict_model(tmp_path):
    rng = random.Random(99)
    keys = [f"k{i:03d}" for i in range(60)]
    model: dict = {}
    with LSMStore(tmp_path, memtable_limit=9, sync=False) as db:
        for step in range(800):
            k = rng.choice(keys)
            r = rng.random()
            if r < 0.6:
                db.put(k, f"v{step}")
                model[k] = f"v{step}"
            elif r < 0.9:
                db.delete(k)
                model.pop(k, None)
            elif r < 0.95:
                db.compact()
            else:
                db.flush()
            if step % 50 == 0:
                lo, hi = sorted(rng.sample(keys, 2))
                expected = sorted((x, v) for x, v in model.items() if lo <= x < hi)
                assert db.scan(lo, hi) == expected
        assert db.scan() == sorted(model.items())
