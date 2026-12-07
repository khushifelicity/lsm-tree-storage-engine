#!/usr/bin/env python3
"""Interactive shell for the LSM store (stretch goal).

Usage::

    python lsm_shell.py --db ./data [--memtable-limit 1000] [--no-sync]

Commands: put <key> <value...>, get <key>, delete <key>, scan [start] [end],
flush, compact, stats, help, quit. Commands can also be piped in, one per line.
"""
from __future__ import annotations

import argparse
import cmd
import os
import sys

from lsm import LSMError, LSMStore


class LSMShell(cmd.Cmd):
    intro = "LSM shell. Type help for commands, quit to exit."
    prompt = "lsm> "

    def __init__(self, db: LSMStore, path: str, **kw) -> None:
        super().__init__(**kw)
        self.db = db
        self.path = path

    # Turn engine errors into one-line messages instead of tracebacks.
    def onecmd(self, line):
        try:
            return super().onecmd(line)
        except (LSMError, ValueError, TypeError) as exc:
            print(f"error: {exc}")
            return False

    def emptyline(self):
        return False

    def default(self, line):
        print(f"unknown command: {line.split()[0]} (type help)")

    def do_put(self, arg):
        """put <key> <value>   store a value (the value may contain spaces)"""
        parts = arg.split(maxsplit=1)
        if len(parts) != 2:
            print("usage: put <key> <value>")
            return
        self.db.put(parts[0], parts[1])
        print("OK")

    def do_get(self, arg):
        """get <key>           print the value, or (nil) if missing/deleted"""
        if not arg.strip():
            print("usage: get <key>")
            return
        value = self.db.get(arg.strip())
        print("(nil)" if value is None else value)

    def do_delete(self, arg):
        """delete <key>        write a tombstone"""
        if not arg.strip():
            print("usage: delete <key>")
            return
        self.db.delete(arg.strip())
        print("OK")

    def do_scan(self, arg):
        """scan [start] [end]  list live keys with start <= key < end"""
        parts = arg.split()
        if len(parts) > 2:
            print("usage: scan [start] [end]")
            return
        start = parts[0] if parts else None
        end = parts[1] if len(parts) > 1 else None
        rows = self.db.scan(start, end)
        for k, v in rows:
            print(f"{k} = {v}")
        print(f"({len(rows)} keys)")

    def do_flush(self, arg):
        """flush               write the memtable to a new SSTable"""
        self.db.flush()
        print(f"OK ({self.db.sstable_count} SSTables)")

    def do_compact(self, arg):
        """compact             merge all SSTables into one"""
        before = self.db.sstable_count
        self.db.compact()
        print(f"OK ({before} -> {self.db.sstable_count} SSTables)")

    def do_stats(self, arg):
        """stats               show SSTable files and WAL size"""
        files = sorted(n for n in os.listdir(self.path) if n.startswith("sst_"))
        wal = os.path.join(self.path, "wal.log")
        print(f"directory: {self.path}")
        print(f"sstables:  {len(files)} {' '.join(files)}")
        print(f"wal.log:   {os.path.getsize(wal) if os.path.exists(wal) else 0} bytes")

    def do_quit(self, arg):
        """quit                close the database and exit"""
        return True

    do_exit = do_quit

    def do_EOF(self, arg):
        print()
        return True


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description="Interactive LSM store shell")
    ap.add_argument("--db", required=True, help="database directory")
    ap.add_argument("--memtable-limit", type=int, default=1000)
    ap.add_argument("--no-sync", action="store_true")
    args = ap.parse_args(argv)
    try:
        db = LSMStore(args.db, memtable_limit=args.memtable_limit, sync=not args.no_sync)
    except LSMError as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 2
    try:
        shell = LSMShell(db, args.db)
        if not sys.stdin.isatty():
            shell.intro = None
            shell.prompt = ""
        shell.cmdloop()
    finally:
        db.close()
    return 0


if __name__ == "__main__":
    sys.exit(main())
