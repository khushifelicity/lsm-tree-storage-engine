"""Web demo API for the LSM-Tree engine (runs as a Vercel Python function).

Serverless functions keep no files between requests, so this API is
stateless: the browser keeps the database files (wal.log, manifest.json,
sst_*.json) and sends them with every request. The function writes them to a
fresh temporary folder, opens a real ``LSMStore`` on it (which runs normal
crash recovery: manifest load + WAL replay), performs one operation, closes
the store and sends the updated files back.
"""
from __future__ import annotations

import json
import os
import re
import shutil
import sys
import tempfile
from http.server import BaseHTTPRequestHandler

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if ROOT not in sys.path:
    sys.path.insert(0, ROOT)

from lsm import LSMStore  # noqa: E402
from lsm.errors import LSMError  # noqa: E402

FILE_NAME_RE = re.compile(r"^(wal\.log|manifest\.json|sst_\d{6}\.json)$")
MAX_FILES = 60
MAX_TOTAL_BYTES = 300_000
MAX_KEY_CHARS = 64
MAX_VALUE_CHARS = 256
MAX_BODY_BYTES = 400_000

SAMPLE_DATA = [
    ("apple", "red"), ("banana", "yellow"), ("cherry", "dark red"),
    ("date", "brown"), ("elderberry", "purple"), ("fig", "green"),
    ("grape", "violet"), ("kiwi", "fuzzy green"),
    ("apple", "green (updated)"), ("banana", None),
]


class DemoError(Exception):
    """A user-facing error (bad input). Returned as HTTP 400."""


def _clean_key(value: object, label: str = "key") -> str:
    if not isinstance(value, str) or value.strip() == "":
        raise DemoError(f"Please type a {label}.")
    if len(value) > MAX_KEY_CHARS:
        raise DemoError(f"The {label} is too long (max {MAX_KEY_CHARS} characters).")
    return value


def _clean_value(value: object) -> str:
    if not isinstance(value, str) or value == "":
        raise DemoError("Please type a value.")
    if len(value) > MAX_VALUE_CHARS:
        raise DemoError(f"The value is too long (max {MAX_VALUE_CHARS} characters).")
    return value


def _write_files(dirpath: str, files: object) -> None:
    if files is None:
        return
    if not isinstance(files, dict) or len(files) > MAX_FILES:
        raise DemoError("Saved database is not valid. Click Reset.")
    total = 0
    for name, content in files.items():
        if not isinstance(name, str) or not FILE_NAME_RE.match(name):
            raise DemoError("Saved database has an unknown file. Click Reset.")
        if not isinstance(content, str):
            raise DemoError("Saved database is not valid. Click Reset.")
        data = content.encode("utf-8")
        total += len(data)
        if total > MAX_TOTAL_BYTES:
            raise DemoError("The demo database is full. Click Compact or Reset.")
        with open(os.path.join(dirpath, name), "wb") as fh:
            fh.write(data)


def _read_files(dirpath: str) -> dict:
    out = {}
    for name in sorted(os.listdir(dirpath)):
        if FILE_NAME_RE.match(name):
            with open(os.path.join(dirpath, name), "rb") as fh:
                out[name] = fh.read().decode("utf-8")
    return out


def _state(store: LSMStore, files: dict, limit: int) -> dict:
    memtable = sorted(store._memtable.items())  # demo peeks at internals
    sstables = []
    for sst in reversed(store._sstables):  # newest first
        sstables.append({
            "name": sst.filename,
            "min_key": sst.min_key,
            "max_key": sst.max_key,
            "entries": [[k, v] for k, v in sst.entries],
        })
    wal_lines = [ln for ln in files.get("wal.log", "").splitlines() if ln.strip()]
    manifest = json.loads(files["manifest.json"]) if "manifest.json" in files else None
    live = store.scan()
    return {
        "memtable": [[k, v] for k, v in memtable],
        "memtable_limit": limit,
        "sstables": sstables,
        "wal": wal_lines,
        "manifest": manifest,
        "live_keys": len(live),
        "disk_bytes": sum(len(c.encode("utf-8")) for c in files.values()),
    }


def run(payload: dict) -> dict:
    """Run one operation. Returns the JSON response body."""
    if not isinstance(payload, dict):
        raise DemoError("Bad request.")
    op = payload.get("op")
    limit = payload.get("memtable_limit", 4)
    if type(limit) is not int or not 2 <= limit <= 20:
        raise DemoError("Memtable limit must be between 2 and 20.")

    tmp = tempfile.mkdtemp(prefix="lsm-demo-")
    try:
        _write_files(tmp, payload.get("files"))
        had_wal = os.path.exists(os.path.join(tmp, "wal.log"))
        store = LSMStore(tmp, memtable_limit=limit, sync=False)
        try:
            recovered = len(store._memtable)
            sst_before = store.sstable_count
            result = None
            if op == "state":
                message = "Opened the database."
            elif op == "put":
                key = _clean_key(payload.get("key"))
                value = _clean_value(payload.get("value"))
                store.put(key, value)
                message = f"PUT {key!r} = {value!r}"
            elif op == "get":
                key = _clean_key(payload.get("key"))
                result = store.get(key)
                where = _where(store, key)
                if result is not None:
                    message = f"GET {key!r} -> {result!r}  (found in {where})"
                elif where is None:
                    message = f"GET {key!r} -> not found  (checked memtable and every SSTable)"
                else:
                    message = f"GET {key!r} -> deleted  (tombstone found in {where})"
            elif op == "delete":
                key = _clean_key(payload.get("key"))
                store.delete(key)
                message = f"DELETE {key!r} (wrote a tombstone)"
            elif op == "scan":
                start = payload.get("start") or None
                end = payload.get("end") or None
                if start is not None:
                    start = _clean_key(start, "start key")
                if end is not None:
                    end = _clean_key(end, "end key")
                result = [[k, v] for k, v in store.scan(start, end)]
                message = f"SCAN [{start or 'start'} .. {end or 'end'}) -> {len(result)} keys"
            elif op == "flush":
                n = len(store._memtable)
                store.flush()
                message = (f"FLUSH wrote {n} entries to a new SSTable" if n
                           else "FLUSH: memtable is empty, nothing to do")
            elif op == "compact":
                n = store.sstable_count
                store.compact()
                message = (f"COMPACT merged {n} SSTables into {store.sstable_count}"
                           if n else "COMPACT: no SSTables yet, nothing to do")
            elif op == "sample":
                for key, value in SAMPLE_DATA:
                    if value is None:
                        store.delete(key)
                    else:
                        store.put(key, value)
                message = f"Loaded {len(SAMPLE_DATA)} sample writes (with one update and one delete)"
            else:
                raise DemoError("Unknown operation.")
            flushed = store.sstable_count - sst_before if op in ("put", "delete", "sample") else 0
            if flushed > 0:
                message += f"  ->  memtable was full, auto-flushed {flushed} SSTable(s)"
        finally:
            store.close()

        # Re-open once more to read the state exactly as it is on disk.
        files = _read_files(tmp)
        with LSMStore(tmp, memtable_limit=limit, sync=False) as fresh:
            state = _state(fresh, files, limit)
        return {
            "ok": True,
            "message": message,
            "result": result,
            "recovered_from_wal": recovered if had_wal else 0,
            "state": state,
            "files": files,
        }
    finally:
        shutil.rmtree(tmp, ignore_errors=True)


def _where(store: LSMStore, key: str):
    if key in store._memtable:
        return "memtable"
    for sst in reversed(store._sstables):
        if sst.min_key <= key <= sst.max_key and any(k == key for k, _ in sst.entries):
            return sst.filename
    return None


class handler(BaseHTTPRequestHandler):
    def _send(self, status: int, body: dict) -> None:
        data = json.dumps(body).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Cache-Control", "no-store")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def do_GET(self) -> None:
        self._send(200, {"ok": True, "service": "lsm-demo"})

    def do_POST(self) -> None:
        try:
            length = int(self.headers.get("Content-Length") or 0)
            if length <= 0 or length > MAX_BODY_BYTES:
                raise DemoError("Request is empty or too large.")
            payload = json.loads(self.rfile.read(length).decode("utf-8"))
            self._send(200, run(payload))
        except DemoError as exc:
            self._send(400, {"ok": False, "error": str(exc)})
        except (LSMError, ValueError, TypeError) as exc:
            self._send(400, {"ok": False, "error": f"{type(exc).__name__}: {exc}"})
        except Exception as exc:  # pragma: no cover - last-resort guard
            self._send(500, {"ok": False, "error": f"Server error: {type(exc).__name__}"})
