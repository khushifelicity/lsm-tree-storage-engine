"""Command-line shell tests."""
from __future__ import annotations

import contextlib
import io

from lsm import LSMStore
from lsm_shell import LSMShell


def _run(tmp_path, script: str) -> str:
    out = io.StringIO()
    with LSMStore(tmp_path, memtable_limit=100, sync=False) as db:
        shell = LSMShell(db, str(tmp_path), stdin=io.StringIO(script), stdout=out)
        shell.use_rawinput = False
        shell.intro = None
        shell.prompt = ""
        with contextlib.redirect_stdout(out):
            shell.cmdloop()
    return out.getvalue()


def test_shell_put_get_delete_scan_flush_compact(tmp_path):
    out = _run(tmp_path, "\n".join([
        "put user:1 alice smith",
        "put user:2 bob",
        "get user:1",
        "flush",
        "delete user:2",
        "flush",
        "compact",
        "get user:2",
        "scan",
        "quit",
    ]))
    lines = out.splitlines()
    assert "alice smith" in lines
    assert "OK (2 -> 1 SSTables)" in lines
    assert "(nil)" in lines
    assert "user:1 = alice smith" in lines and "(1 keys)" in lines


def test_shell_reports_errors_without_crashing(tmp_path):
    out = _run(tmp_path, "get\nput onlykey\nfrobnicate\nscan b a\nquit\n")
    assert "usage: get <key>" in out
    assert "usage: put <key> <value>" in out
    assert "unknown command: frobnicate" in out
    assert "(0 keys)" in out
