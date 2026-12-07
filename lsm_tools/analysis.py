"""Workload analysis: distributions, latency percentiles, hot keys, plots.

Implements FR-08 / FR-09 and the metric dictionary (PRD Section 10):

* read count = number of GET ops; write count = number of PUT + DELETE ops,
* read/write ratio = read count / write count ("N/A" when there are no writes),
* operation distribution = share of each op type, overall and per time window,
* query response time = p50 and p95 of ``get()`` latency (``latency_us``) per
  fixed-width ``dataset_size`` bucket.

Every percentage guards its denominator: an empty input reports ``"N/A"``.
Plots use matplotlib's non-interactive Agg backend, so they render on servers
and CI without a display.
"""
from __future__ import annotations

import math
from typing import Dict, Optional, Union

import matplotlib

matplotlib.use("Agg")  # must precede pyplot import; no display needed
import matplotlib.pyplot as plt  # noqa: E402
from matplotlib.ticker import MaxNLocator  # noqa: E402
import pandas as pd  # noqa: E402

NA = "N/A"
OPS = ("GET", "PUT", "DELETE")
Number = Union[float, str]

# Validated categorical slots 1-3 (see README "Plot styling").
OP_COLORS = {"GET": "#257de0", "PUT": "#f47230", "DELETE": "#00b894"}
P50_COLOR, P95_COLOR = "#257de0", "#f47230"
TEXT, MUTED, GRID = "#191919", "#666666", "#e6e6e6"

# Candidate time windows, smallest first; the first giving <= MAX_WINDOWS wins.
_WINDOWS = ["1s", "5s", "10s", "30s", "1min", "5min", "15min", "1h", "6h", "1D", "7D"]
MAX_WINDOWS = 20


def _pct(part: int, whole: int) -> Number:
    return round(100.0 * part / whole, 1) if whole else NA


# ----------------------------------------------------------- distributions
def distribution(df: pd.DataFrame) -> Dict:
    """Overall op counts and percentages (PRD Section 9 summary format)."""
    counts = {op: int((df["op"] == op).sum()) for op in OPS}
    total = sum(counts.values())
    reads = counts["GET"]
    writes = counts["PUT"] + counts["DELETE"]
    return {
        "total_ops": total,
        "counts": counts,
        "percentages": {op: _pct(n, total) for op, n in counts.items()},
        "read_count": reads,
        "write_count": writes,
        "read_pct": _pct(reads, total),
        "write_pct": _pct(writes, total),
        "read_write_ratio": round(reads / writes, 3) if writes else NA,
    }


def pick_window(df: pd.DataFrame) -> Optional[str]:
    """Smallest standard window that splits the run into <= MAX_WINDOWS."""
    ts = df["timestamp"].dropna() if "timestamp" in df.columns else pd.Series([], dtype="datetime64[ns]")
    if ts.empty:
        return None
    span = ts.max() - ts.min()
    for w in _WINDOWS:
        if span / pd.Timedelta(w) < MAX_WINDOWS:
            return w
    return _WINDOWS[-1]


def distribution_by_window(df: pd.DataFrame, window: Optional[str] = None) -> pd.DataFrame:
    """Per-window op counts and read/write percentages.

    Rows without a timestamp are left out (they cannot be placed in time).
    Returns an empty frame when the workload has no timestamps.
    """
    cols = ["window_start", *OPS, "total", "read_pct", "write_pct"]
    if "timestamp" not in df.columns or df["timestamp"].dropna().empty:
        return pd.DataFrame(columns=cols)
    window = window or pick_window(df)
    timed = df.dropna(subset=["timestamp"])
    grouped = (
        timed.groupby([timed["timestamp"].dt.floor(window), "op"])
        .size()
        .unstack(fill_value=0)
        .reindex(columns=list(OPS), fill_value=0)
    )
    grouped.index.name = "window_start"
    out = grouped.reset_index()
    out["total"] = out[list(OPS)].sum(axis=1)
    out["read_pct"] = [_pct(g, t) for g, t in zip(out["GET"], out["total"])]
    out["write_pct"] = [_pct(p + d, t) for p, d, t in zip(out["PUT"], out["DELETE"], out["total"])]
    return out[cols]


def hot_keys(df: pd.DataFrame, top: int = 10) -> pd.DataFrame:
    """Most frequently read and written keys (good-to-have hot-spot analysis)."""
    reads = df.loc[df["op"] == "GET", "key"].value_counts().head(top)
    writes = df.loc[df["op"] != "GET", "key"].value_counts().head(top)
    rows = [("read", k, int(n)) for k, n in reads.items()]
    rows += [("write", k, int(n)) for k, n in writes.items()]
    return pd.DataFrame(rows, columns=["kind", "key", "count"])


# ----------------------------------------------------------------- latency
def has_latency(df: pd.DataFrame) -> bool:
    return {"latency_us", "dataset_size"} <= set(df.columns)


def _nice_width(max_size: int, buckets: int) -> int:
    """Round ``max_size / buckets`` up to 1, 2 or 5 times a power of ten."""
    raw = max(1, math.ceil((max_size + 1) / buckets))
    mag = 10 ** int(math.floor(math.log10(raw)))
    for m in (1, 2, 5, 10):
        if m * mag >= raw:
            return m * mag
    return 10 * mag


def latency_by_size(
    df: pd.DataFrame, bucket_width: Optional[int] = None, buckets: int = 10
) -> pd.DataFrame:
    """p50/p95 get() latency per fixed-width dataset-size bucket (Rule 7)."""
    cols = ["bucket_start", "bucket_end", "reads", "p50_us", "p95_us", "mean_sstables"]
    if not has_latency(df):
        return pd.DataFrame(columns=cols)
    reads = df.loc[df["op"] == "GET"].copy()
    if reads.empty:
        return pd.DataFrame(columns=cols)
    reads["latency_us"] = pd.to_numeric(reads["latency_us"], errors="coerce")
    reads["dataset_size"] = pd.to_numeric(reads["dataset_size"], errors="coerce")
    reads = reads.dropna(subset=["latency_us", "dataset_size"])
    if reads.empty:
        return pd.DataFrame(columns=cols)
    width = bucket_width or _nice_width(int(reads["dataset_size"].max()), buckets)
    reads["bucket_start"] = (reads["dataset_size"] // width * width).astype("int64")
    has_sst = "sstable_count" in reads.columns
    g = reads.groupby("bucket_start")
    out = pd.DataFrame({
        "reads": g.size(),
        "p50_us": g["latency_us"].quantile(0.50).round(3),
        "p95_us": g["latency_us"].quantile(0.95).round(3),
        "mean_sstables": (
            g["sstable_count"].apply(lambda s: pd.to_numeric(s).mean()).round(1)
            if has_sst else float("nan")
        ),
    }).reset_index()
    out["bucket_end"] = out["bucket_start"] + width
    return out[cols]


# ------------------------------------------------------------------- plots
def _style(ax, title: str, xlabel: str, ylabel: str) -> None:
    ax.set_title(title, loc="left", fontsize=13, color=TEXT, pad=12)
    ax.set_xlabel(xlabel, color=MUTED)
    ax.set_ylabel(ylabel, color=MUTED)
    for side in ("top", "right"):
        ax.spines[side].set_visible(False)
    for side in ("left", "bottom"):
        ax.spines[side].set_color(GRID)
    ax.tick_params(colors=MUTED)
    ax.grid(axis="y", color=GRID, linewidth=0.8)
    ax.set_axisbelow(True)
    if ylabel in ("count", "operations"):
        ax.yaxis.set_major_locator(MaxNLocator(integer=True))


def _note(ax, text: str) -> None:
    ax.text(0.5, 0.5, text, transform=ax.transAxes, ha="center", va="center",
            color=MUTED, fontsize=11, wrap=True)


def plot_distribution(dist: Dict, path: str) -> None:
    """Bar chart of op counts, each bar labelled with count and percentage."""
    fig, ax = plt.subplots(figsize=(7, 4.2))
    _style(ax, f"Operation mix ({dist['total_ops']:,} ops)", "operation", "count")
    if dist["total_ops"] == 0:
        ax.set_xticks([])
        _note(ax, "Empty workload: no operations to show (N/A)")
    else:
        xs = list(OPS)
        ys = [dist["counts"][op] for op in xs]
        bars = ax.bar(xs, ys, width=0.55, color=[OP_COLORS[op] for op in xs])
        for bar, op in zip(bars, xs):
            pct = dist["percentages"][op]
            ax.annotate(f"{dist['counts'][op]:,}\n{pct}%", (bar.get_x() + bar.get_width() / 2, bar.get_height()),
                        xytext=(0, 4), textcoords="offset points", ha="center", va="bottom",
                        color=TEXT, fontsize=10)
        ax.set_ylim(0, max(ys) * 1.25 or 1)
        ratio = dist["read_write_ratio"]
        ax.text(1.0, 1.02, f"read {dist['read_pct']}% · write {dist['write_pct']}% · R/W ratio {ratio}",
                transform=ax.transAxes, ha="right", va="bottom", color=MUTED, fontsize=9)
    fig.tight_layout()
    fig.savefig(path, dpi=144)
    plt.close(fig)


def plot_distribution_over_time(windows: pd.DataFrame, path: str) -> None:
    """Stacked bars of op counts per time window."""
    fig, ax = plt.subplots(figsize=(9, 4.2))
    _style(ax, "Operation mix per time window", "window start", "operations")
    if windows.empty:
        ax.set_xticks([])
        _note(ax, "No timestamps in this workload: time-window analysis not available")
    else:
        labels = [ts.strftime("%H:%M:%S") for ts in windows["window_start"]]
        x = range(len(labels))
        bottom = [0] * len(labels)
        for op in OPS:
            vals = list(windows[op])
            ax.bar(x, vals, bottom=bottom, width=0.7, color=OP_COLORS[op], label=op,
                   edgecolor="white", linewidth=1)
            bottom = [b + v for b, v in zip(bottom, vals)]
        ax.set_xticks(list(x), labels, rotation=45, ha="right", fontsize=8)
        ax.legend(frameon=False, ncol=3, loc="upper right", bbox_to_anchor=(1, 1.12))
    fig.tight_layout()
    fig.savefig(path, dpi=144)
    plt.close(fig)


def plot_latency(lat: pd.DataFrame, path: str, reason_if_empty: str = "") -> None:
    """p50 and p95 get() latency against dataset size."""
    fig, ax = plt.subplots(figsize=(8, 4.5))
    _style(ax, "get() latency vs. dataset size", "distinct live keys (bucket start)",
           "latency (µs)")
    if lat.empty:
        ax.set_xticks([])
        _note(ax, reason_if_empty or "No reads in this workload: latency plot not available (N/A)")
    else:
        x = lat["bucket_start"]
        ax.plot(x, lat["p95_us"], color=P95_COLOR, linewidth=2, marker="o", markersize=5, label="p95")
        ax.plot(x, lat["p50_us"], color=P50_COLOR, linewidth=2, marker="o", markersize=5, label="p50")
        for col, color in (("p95_us", P95_COLOR), ("p50_us", P50_COLOR)):
            ax.annotate(f"{lat[col].iloc[-1]:.1f}", (x.iloc[-1], lat[col].iloc[-1]),
                        xytext=(6, 0), textcoords="offset points", va="center",
                        color=TEXT, fontsize=9)
        ax.set_ylim(bottom=0)
        ax.legend(frameon=False, loc="upper left")
        if len(lat) < 2:
            ax.text(0.5, -0.22, "Only one dataset-size bucket: the trend is not meaningful",
                    transform=ax.transAxes, ha="center", color=MUTED, fontsize=9)
    fig.tight_layout()
    fig.savefig(path, dpi=144)
    plt.close(fig)
