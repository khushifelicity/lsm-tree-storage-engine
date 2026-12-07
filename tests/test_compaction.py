"""Compaction (FR-05, Rule 4) and orphan-file recovery tests."""
from __future__ import annotations

import json
import os
import random

import pytest

from lsm import CorruptFileError, LSMStore
from lsm.manifest import MANIFEST_FILENAME


def _sst_files(path):
    return sorted(n for n in os.listdir(path) if n.startswith("sst_"))


def _manifest(path):
    with open(os.path.join(path, MANIFEST_FILENAME), encoding="utf-8") as fh:
        return json.load(fh)


def test_compact_merges_all_sstables_into_one(tmp_path):
    with LSMStore(tmp_path, memtable_limit=2, sync=False) as db:
        for i in range(10):
            db.put(f"k{i}", f"v{i}")
        assert db.sstable_count == 5

        db.compact()

        assert db.sstable_count == 1
        assert _sst_files(tmp_path) == ["sst_000006.json"]
        assert _manifest(tmp_path)["live_files"] == ["sst_000006.json"]
        for i in range(10):
            assert db.get(f"k{i}") == f"v{i}"


def test_compact_keeps_newest_value_for_overwritten_key(tmp_path):
    with LSMStore(tmp_path, memtable_limit=1, sync=False) as db:
        for i in range(5):
            db.put("hot", f"v{i}")
        db.compact()
        assert db.get("hot") == "v4"

    with open(tmp_path / "sst_000006.json", encoding="utf-8") as fh:
        sst = json.load(fh)
    assert sst["entries"] == [["hot", "v4"]]


def test_compact_drops_tombstones_and_deleted_values(tmp_path):
    with LSMStore(tmp_path, memtable_limit=100, sync=False) as db:
        db.put("a", "1")
        db.put("b", "1")
        db.flush()
        db.delete("a")
        db.delete("never-existed")
        db.flush()

        db.compact()
        assert db.get("a") is None
        assert db.get("b") == "1"

    files = _sst_files(tmp_path)
    assert len(files) == 1
    with open(tmp_path / files[0], encoding="utf-8") as fh:
        sst = json.load(fh)
    # Neither the old value nor the tombstone survives.
    assert sst["entries"] == [["b", "1"]]
    assert sst["entry_count"] == 1


def test_compact_when_everything_is_deleted_leaves_no_files(tmp_path):
    with LSMStore(tmp_path, memtable_limit=100, sync=False) as db:
        db.put("a", "1")
        db.flush()
        db.delete("a")
        db.flush()
        db.compact()
        assert db.sstable_count == 0
        assert db.get("a") is None

    assert _sst_files(tmp_path) == []
    assert _manifest(tmp_path)["live_files"] == []
    with LSMStore(tmp_path, sync=False) as db:
        assert db.get("a") is None


def test_compact_does_not_touch_memtable(tmp_path):
    with LSMStore(tmp_path, memtable_limit=100, sync=False) as db:
        db.put("a", "old")
        db.flush()
        db.put("a", "new")  # still in memtable
        db.delete("b")      # tombstone in memtable
        db.compact()
        assert db.get("a") == "new"
        assert db.get("b") is None

    with LSMStore(tmp_path, sync=False) as db:
        assert db.get("a") == "new"


def test_compacted_data_survives_restart_and_more_flushes(tmp_path):
    with LSMStore(tmp_path, memtable_limit=3, sync=False) as db:
        for i in range(9):
            db.put(f"k{i}", "x")
        db.compact()
        db.put("k0", "y")
        db.flush()

    with LSMStore(tmp_path, memtable_limit=3, sync=False) as db:
        assert db.get("k0") == "y"
        assert db.get("k8") == "x"
        assert db.sstable_count == 2


def test_crash_before_manifest_update_keeps_old_files(tmp_path):
    """Simulate a crash after the merged file is renamed in but before the
    manifest is rewritten: the new file is an orphan and is removed."""
    with LSMStore(tmp_path, memtable_limit=1, sync=False) as db:
        db.put("a", "1")
        db.put("b", "2")
    before = _manifest(tmp_path)
    orphan = tmp_path / f"sst_{before['next_file_id']:06d}.json"
    orphan.write_text("{half written", encoding="utf-8")

    with LSMStore(tmp_path, sync=False) as db:
        assert not orphan.exists()
        assert db.get("a") == "1"
        assert db.get("b") == "2"


def test_crash_after_manifest_update_removes_old_files(tmp_path):
    """Simulate a crash after the manifest lists only the merged file but
    before the old files were deleted."""
    with LSMStore(tmp_path, memtable_limit=1, sync=False) as db:
        db.put("a", "1")
        db.put("b", "2")
    saved = {n: (tmp_path / n).read_bytes() for n in _sst_files(tmp_path)}
    with LSMStore(tmp_path, sync=False) as db:
        db.compact()
    for name, data in saved.items():  # put the "undeleted" old files back
        (tmp_path / name).write_bytes(data)

    with LSMStore(tmp_path, sync=False) as db:
        assert db.sstable_count == 1
        assert db.get("a") == "1"
    assert _sst_files(tmp_path) == _manifest(tmp_path)["live_files"]


def test_missing_manifest_with_sstables_refuses_to_open(tmp_path):
    with LSMStore(tmp_path, memtable_limit=1, sync=False) as db:
        db.put("a", "1")
        db.put("b", "2")
    os.unlink(tmp_path / MANIFEST_FILENAME)

    with pytest.raises(CorruptFileError) as exc_info:
        LSMStore(tmp_path, sync=False)
    assert exc_info.value.filename == MANIFEST_FILENAME
    assert (tmp_path / "sst_000002.json").exists()  # nothing was deleted


def test_crash_during_first_flush_recovers_from_wal(tmp_path):
    with LSMStore(tmp_path, memtable_limit=100, sync=False) as db:
        db.put("a", "1")
    # First SSTable renamed in, manifest never written, WAL still intact.
    (tmp_path / "sst_000001.json").write_text("{}", encoding="utf-8")

    with LSMStore(tmp_path, sync=False) as db:
        assert db.get("a") == "1"
    assert not (tmp_path / "sst_000001.json").exists()


@pytest.mark.parametrize("seed", [1, 7, 2026])
def test_randomized_model_with_compaction(tmp_path, seed):
    """Random put/delete/flush/compact/reopen sequences match a plain dict."""
    rng = random.Random(seed)
    keys = [f"key:{i:03d}" for i in range(40)]
    model: dict = {}
    db = LSMStore(tmp_path, memtable_limit=7, sync=False)
    try:
        for step in range(1500):
            op = rng.choices(
                ["put", "delete", "flush", "compact", "reopen"],
                weights=[55, 25, 8, 7, 5],
            )[0]
            k = rng.choice(keys)
            if op == "put":
                v = f"v{step}"
                db.put(k, v)
                model[k] = v
            elif op == "delete":
                db.delete(k)
                model.pop(k, None)
            elif op == "flush":
                db.flush()
            elif op == "compact":
                db.compact()
            else:
                db.close()
                db = LSMStore(tmp_path, memtable_limit=7, sync=False)
            probe = rng.choice(keys)
            assert db.get(probe) == model.get(probe), f"seed={seed} step={step}"
        for k in keys:
            assert db.get(k) == model.get(k)
    finally:
        db.close()
