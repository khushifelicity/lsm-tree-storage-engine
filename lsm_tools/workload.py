"""Load and validate a key-value workload CSV with pandas (FR-07, Rule 6).

Expected columns (PRD Section 8)::

    seq,op,key,value,timestamp

``timestamp`` is optional. Rows that break a rule are *excluded* and reported,
never silently treated as valid:

* ``seq`` must be an integer,
* ``op`` must be one of GET, PUT, DELETE (case-insensitive, surrounding
  spaces ignored),
* ``key`` must be a non-empty string of at most 1024 UTF-8 bytes,
* PUT rows must have a non-empty ``value`` (GET/DELETE values are ignored),
* a non-empty ``timestamp`` must parse as a date-time.

A missing file, unreadable CSV or missing required column raises
:class:`lsm.WorkloadFormatError`.
"""
from __future__ import annotations

import os
from dataclasses import dataclass, field
from typing import List, Optional

import pandas as pd

from lsm import WorkloadFormatError
from lsm.store import MAX_KEY_BYTES

REQUIRED_COLUMNS = ("seq", "op", "key", "value")
OPTIONAL_COLUMNS = ("timestamp",)
VALID_OPS = ("GET", "PUT", "DELETE")


@dataclass
class InvalidRow:
    """One excluded row. ``line`` is the 1-based line number in the file."""

    line: int
    reason: str


@dataclass
class Workload:
    """Validated workload plus a report of the rows that were excluded."""

    df: pd.DataFrame
    total_rows: int
    invalid: List[InvalidRow] = field(default_factory=list)

    @property
    def excluded_rows(self) -> int:
        return len(self.invalid)

    @property
    def has_timestamps(self) -> bool:
        return "timestamp" in self.df.columns and self.df["timestamp"].notna().any()

    def report(self) -> str:
        """Human-readable one-paragraph validation summary."""
        msg = f"{len(self.df)} valid of {self.total_rows} rows"
        if self.invalid:
            first = self.invalid[0]
            msg += (
                f"; {self.excluded_rows} excluded "
                f"(first invalid row: line {first.line}: {first.reason})"
            )
        return msg


def _row_problem(seq: str, op: str, key: str, value: str, ts: Optional[str]) -> Optional[str]:
    try:
        int(seq)
    except ValueError:
        return f"seq {seq!r} is not an integer"
    if op not in VALID_OPS:
        return f"op {op!r} is not one of GET, PUT, DELETE"
    if key == "":
        return "key is empty"
    if len(key.encode("utf-8")) > MAX_KEY_BYTES:
        return f"key is longer than {MAX_KEY_BYTES} bytes"
    if op == "PUT" and value == "":
        return "PUT row has no value"
    if ts:
        try:
            pd.Timestamp(ts)
        except (ValueError, TypeError):
            return f"timestamp {ts!r} is not a valid date-time"
    return None


def load_workload(path: str) -> Workload:
    """Read ``path`` and return the valid rows plus an exclusion report."""
    if not os.path.isfile(path):
        raise WorkloadFormatError(f"workload file not found: {path}")
    try:
        # dtype=str + keep_default_na=False: "" stays "", and a literal value
        # such as "NA" or "null" stays a string instead of becoming NaN.
        raw = pd.read_csv(path, dtype=str, keep_default_na=False)
    except pd.errors.EmptyDataError:
        raise WorkloadFormatError(f"{path}: file is empty (no header row)") from None
    except (pd.errors.ParserError, UnicodeDecodeError) as exc:
        raise WorkloadFormatError(f"{path}: not a readable CSV file: {exc}") from None

    raw.columns = [str(c).strip() for c in raw.columns]
    missing = [c for c in REQUIRED_COLUMNS if c not in raw.columns]
    if missing:
        raise WorkloadFormatError(
            f"{path}: missing required column(s): {', '.join(missing)} "
            f"(expected header: seq,op,key,value[,timestamp])"
        )

    has_ts = "timestamp" in raw.columns
    raw["op"] = raw["op"].str.strip().str.upper()

    invalid: List[InvalidRow] = []
    keep: List[bool] = []
    for idx, row in enumerate(raw.itertuples(index=False)):
        ts = getattr(row, "timestamp") if has_ts else None
        problem = _row_problem(row.seq.strip(), row.op, row.key, row.value, ts)
        if problem:
            invalid.append(InvalidRow(line=idx + 2, reason=problem))  # +1 header, +1 1-based
        keep.append(problem is None)

    # Known columns first; extra columns (e.g. latency_us from the runner)
    # are kept so analyze.py can read a results file with the same loader.
    known = [c for c in (*REQUIRED_COLUMNS, *OPTIONAL_COLUMNS) if c in raw.columns]
    extra = [c for c in raw.columns if c not in known]
    df = raw.loc[keep, known + extra].copy()
    df["seq"] = df["seq"].str.strip().astype("int64")
    if has_ts:
        df["timestamp"] = pd.to_datetime(df["timestamp"].replace("", None), errors="coerce")
    df.loc[df["op"] != "PUT", "value"] = None
    df = df.sort_values("seq", kind="stable").reset_index(drop=True)
    return Workload(df=df, total_rows=len(raw), invalid=invalid)
