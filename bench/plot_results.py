#!/usr/bin/env python3
"""
Render benchmark charts for the README from results/*/bench_raw.jsonl.

Uses the same filtering as summarize.py: drop warm-ups, keep successful runs,
median with min–max ranges. Host-side only (matplotlib); not used in Docker.

Outputs (under docs/images/ by default):
  task_e2e_by_sink.png   — median task e2e (s) per language, sink, and size
  cpu_rss_10m.png        — CPU in handler (s) and peak RSS (MB) at 10M rows
"""

from __future__ import annotations

import argparse
import json
import statistics
import sys
from collections import defaultdict
from pathlib import Path

# Host-only dependency for regenerating charts (not in the Airflow image).
try:
    import matplotlib

    matplotlib.use("Agg")
    import matplotlib.pyplot as plt
    from matplotlib import patheffects
except ImportError as e:  # pragma: no cover
    sys.stderr.write(
        "matplotlib is required to regenerate charts "
        "(host-side only: pip install matplotlib).\n"
    )
    raise SystemExit(1) from e

LANG_ORDER = ["python", "go", "java", "ts"]
LANG_LABELS = {"python": "Python", "go": "Go", "java": "Java", "ts": "TypeScript"}
# Distinct, stable colors per language (readable on light and dark GitHub themes
# when drawn on an opaque light background).
LANG_COLORS = {
    "python": "#3776AB",
    "go": "#00A7C4",
    "java": "#E76F00",
    "ts": "#7B2D8E",
}

# High-contrast error bars: dark stroke with a light underlay so they stay
# visible on top of saturated bar fills.
ERR_COLOR = "#0D1117"
ERR_UNDERLAY = "#FFFFFF"
ERR_LW = 2.8
ERR_CAP = 7.0
DPI = 260

SINKS = [
    ("results/bench_raw.jsonl", "Postgres → Postgres"),
    ("results/s3/bench_raw.jsonl", "Postgres → RustFS"),
]
SIZES = [("orders_1m", "1M"), ("orders_10m", "10M")]


def load_ok(path: Path) -> list[dict]:
    rows = [json.loads(line) for line in path.open() if line.strip()]
    return [r for r in rows if not r["warmup"] and r["state"] == "success"]


def group(ok: list[dict]) -> dict[tuple[str, str], list[dict]]:
    groups: dict[tuple[str, str], list[dict]] = defaultdict(list)
    for r in ok:
        groups[(r["table"], r["lang"])].append(r)
    return groups


def median_minmax(vals: list[float]) -> tuple[float, float, float]:
    return statistics.median(vals), min(vals), max(vals)


def series(
    groups: dict[tuple[str, str], list[dict]], table: str, key_fn
) -> dict[str, tuple[float, float, float]]:
    out: dict[str, tuple[float, float, float]] = {}
    for lang in LANG_ORDER:
        g = groups.get((table, lang))
        if not g:
            continue
        out[lang] = median_minmax([key_fn(r) for r in g])
    return out


def style_axes(ax, *, ticksize: float = 10) -> None:
    ax.set_axisbelow(True)
    ax.yaxis.grid(True, color="#D0D7DE", linewidth=0.9)
    ax.xaxis.grid(False)
    ax.spines["top"].set_visible(False)
    ax.spines["right"].set_visible(False)
    ax.spines["left"].set_color("#8B949E")
    ax.spines["bottom"].set_color("#8B949E")
    ax.tick_params(colors="#24292F", labelsize=ticksize)
    ax.set_ylim(bottom=0)


def draw_errorbars(ax, x, meds, yerr_lo, yerr_hi) -> None:
    """Draw min–max error bars with a white underlay for contrast on bar fills."""
    common = dict(
        fmt="none",
        capsize=ERR_CAP,
        zorder=5,
        solid_capstyle="round",
    )
    ax.errorbar(
        x,
        meds,
        yerr=[yerr_lo, yerr_hi],
        ecolor=ERR_UNDERLAY,
        elinewidth=ERR_LW + 4.0,
        capthick=ERR_LW + 4.0,
        **common,
    )
    ax.errorbar(
        x,
        meds,
        yerr=[yerr_lo, yerr_hi],
        ecolor=ERR_COLOR,
        elinewidth=ERR_LW,
        capthick=ERR_LW,
        **common,
    )


def annotate_above_errorbars(
    ax,
    xs: list[float],
    meds: list[float],
    err_tops: list[float],
    fmt: str,
    *,
    fontsize: float = 12,
    stagger: bool = False,
) -> None:
    """Place bold value labels clearly above the top of each error bar.

    Uses offset points anchored at the error-bar max so clearance stays correct
    across DPI and layout changes. A white stroke behind each digit keeps labels
    readable over grid lines without a bulky bbox that crowds the cap.
    """
    # Cap clearance (~8pt) + nearly a full digit height of open air.
    base_pts = int(fontsize * 1.7) + 8
    stroke = [patheffects.withStroke(linewidth=4, foreground="#FFFFFF")]
    for i, (x, med, top) in enumerate(zip(xs, meds, err_tops)):
        extra = 14 if stagger and i % 2 else 0
        ax.annotate(
            fmt.format(med),
            xy=(x, top),
            xytext=(0, base_pts + extra),
            textcoords="offset points",
            ha="center",
            va="bottom",
            fontsize=fontsize,
            fontweight="bold",
            color="#0D1117",
            annotation_clip=False,
            zorder=6,
            path_effects=stroke,
        )


def plot_task_e2e(out: Path, sink_groups: list[tuple[str, dict]]) -> None:
    # Sized for GitHub README column width (~670–800px) at high DPI.
    fig, axes = plt.subplots(2, 2, figsize=(9.0, 5.4), facecolor="#FFFFFF", dpi=DPI)
    fig.suptitle(
        "Median task time (queued → end), n=6, Airflow 3.4.1",
        fontsize=15,
        fontweight="bold",
        color="#0D1117",
        y=0.98,
    )

    panels = [
        (0, 0, sink_groups[0][0], sink_groups[0][1], "orders_1m", "1M rows"),
        (0, 1, sink_groups[0][0], sink_groups[0][1], "orders_10m", "10M rows"),
        (1, 0, sink_groups[1][0], sink_groups[1][1], "orders_1m", "1M rows"),
        (1, 1, sink_groups[1][0], sink_groups[1][1], "orders_10m", "10M rows"),
    ]
    pending_labels: list[tuple] = []

    for row, col, sink_name, groups, table, size_label in panels:
        ax = axes[row][col]
        ax.set_facecolor("#FFFFFF")
        data = series(groups, table, lambda r: r["ingest_queued_to_end_s"])
        x = list(range(len(LANG_ORDER)))
        meds = [data[l][0] for l in LANG_ORDER]
        yerr_lo = [data[l][0] - data[l][1] for l in LANG_ORDER]
        yerr_hi = [data[l][2] - data[l][0] for l in LANG_ORDER]
        err_tops = [data[l][2] for l in LANG_ORDER]
        colors = [LANG_COLORS[l] for l in LANG_ORDER]
        ax.bar(
            x,
            meds,
            color=colors,
            width=0.58,
            alpha=0.88,
            edgecolor="#FFFFFF",
            linewidth=0.8,
            zorder=3,
        )
        draw_errorbars(ax, x, meds, yerr_lo, yerr_hi)
        ax.set_xticks(x)
        ax.set_xticklabels([LANG_LABELS[l] for l in LANG_ORDER], fontsize=11)
        ax.set_title(
            f"{sink_name} · {size_label}",
            fontsize=12,
            fontweight="bold",
            color="#0D1117",
            pad=4,
        )
        ax.set_ylabel("Task e2e (s)", fontsize=11, color="#0D1117")
        top = max(err_tops)
        # Headroom for bold labels sitting above error-bar caps.
        ax.set_ylim(0, top * 1.42)
        style_axes(ax, ticksize=11)
        pending_labels.append((ax, x, meds, err_tops, "{:.2f}", 12, False))

    # No legend: x-tick labels already name each language.
    fig.text(
        0.5,
        0.015,
        "Error bars show min–max across measured runs (warm-ups excluded).",
        ha="center",
        fontsize=11,
        color="#57606A",
    )
    fig.subplots_adjust(left=0.07, right=0.99, top=0.93, bottom=0.07, hspace=0.36, wspace=0.20)
    for ax, xs, meds, tops, fmt, fs, stagger in pending_labels:
        annotate_above_errorbars(ax, xs, meds, tops, fmt, fontsize=fs, stagger=stagger)
    out.parent.mkdir(parents=True, exist_ok=True)
    fig.savefig(
        out,
        dpi=DPI,
        facecolor=fig.get_facecolor(),
        edgecolor="none",
        bbox_inches="tight",
        pad_inches=0.08,
    )
    plt.close(fig)


def plot_cpu_rss_10m(out: Path, sink_groups: list[tuple[str, dict]]) -> None:
    fig, axes = plt.subplots(1, 2, figsize=(9.0, 4.4), facecolor="#FFFFFF", dpi=DPI)
    fig.suptitle(
        "CPU time and peak memory at 10M rows (median, n=6)",
        fontsize=15,
        fontweight="bold",
        color="#0D1117",
        y=0.98,
    )

    n_lang = len(LANG_ORDER)
    bar_w = 0.19
    x0 = list(range(len(sink_groups)))
    pending_labels: list[tuple] = []

    def plot_clustered(ax, key_fn, ylabel: str, title: str, fmt: str, headroom: float):
        ax.set_facecolor("#FFFFFF")
        tops: list[float] = []
        label_xs: list[float] = []
        label_meds: list[float] = []
        label_tops: list[float] = []
        # Collect left-to-right within each sink for readable stagger.
        per_sink: list[list[tuple[float, float, float]]] = [
            [] for _ in sink_groups
        ]
        for i, lang in enumerate(LANG_ORDER):
            offsets = [xi + (i - (n_lang - 1) / 2) * bar_w for xi in x0]
            meds, los, his = [], [], []
            for si, (_, groups) in enumerate(sink_groups):
                data = series(groups, "orders_10m", key_fn)[lang]
                meds.append(data[0])
                los.append(data[0] - data[1])
                his.append(data[2] - data[0])
                tops.append(data[2])
                per_sink[si].append((offsets[si], data[0], data[2]))
            ax.bar(
                offsets,
                meds,
                width=bar_w * 0.82,
                color=LANG_COLORS[lang],
                alpha=0.88,
                edgecolor="#FFFFFF",
                linewidth=0.6,
                zorder=3,
                label=LANG_LABELS[lang],
            )
            draw_errorbars(ax, offsets, meds, los, his)
        for sink_pts in per_sink:
            for x, med, top in sink_pts:
                label_xs.append(x)
                label_meds.append(med)
                label_tops.append(top)
        ax.set_xticks(x0)
        ax.set_xticklabels([name for name, _ in sink_groups], fontsize=11)
        ax.set_ylabel(ylabel, fontsize=11, color="#0D1117")
        ax.set_title(title, fontsize=12, fontweight="bold", color="#0D1117", pad=4)
        ax.set_ylim(0, max(tops) * headroom)
        style_axes(ax, ticksize=11)
        pending_labels.append((ax, label_xs, label_meds, label_tops, fmt, 11, True))

    plot_clustered(
        axes[0],
        lambda r: r["ingest"]["cpu_handler_s"],
        "CPU in handler (s)",
        "CPU time",
        "{:.2f}",
        1.48,
    )
    plot_clustered(
        axes[1],
        lambda r: r["ingest"]["peak_rss_mb"],
        "Peak RSS (MB)",
        "Peak memory",
        "{:.0f}",
        1.52,
    )

    handles, labels = axes[0].get_legend_handles_labels()
    # Legend and footnote in separate vertical bands with a clear gap between them.
    fig.legend(
        handles,
        labels,
        loc="upper center",
        ncol=4,
        frameon=False,
        fontsize=12,
        bbox_to_anchor=(0.5, 0.16),
        handlelength=1.3,
        columnspacing=1.8,
        borderaxespad=0.0,
    )
    fig.text(
        0.5,
        0.025,
        "Error bars show min–max. Warm-ups excluded; same aggregates as bench/summarize.py.",
        ha="center",
        fontsize=11,
        color="#57606A",
    )
    fig.subplots_adjust(left=0.08, right=0.99, top=0.91, bottom=0.22, wspace=0.24)
    for ax, xs, meds, tops, fmt, fs, stagger in pending_labels:
        annotate_above_errorbars(ax, xs, meds, tops, fmt, fontsize=fs, stagger=stagger)
    out.parent.mkdir(parents=True, exist_ok=True)
    fig.savefig(
        out,
        dpi=DPI,
        facecolor=fig.get_facecolor(),
        edgecolor="none",
        bbox_inches="tight",
        pad_inches=0.08,
    )
    plt.close(fig)


def verify_against_summary(sink_groups: list[tuple[str, dict]]) -> None:
    """Sanity-check plotted medians match the published TL;DR / summarize tables."""
    expected_e2e = {
        ("Postgres → Postgres", "orders_1m"): {
            "python": 1.96,
            "go": 1.82,
            "java": 2.46,
            "ts": 2.02,
        },
        ("Postgres → Postgres", "orders_10m"): {
            "python": 14.74,
            "go": 14.54,
            "java": 15.08,
            "ts": 14.55,
        },
        ("Postgres → RustFS", "orders_1m"): {
            "python": 5.77,
            "go": 5.51,
            "java": 6.34,
            "ts": 4.23,
        },
        ("Postgres → RustFS", "orders_10m"): {
            "python": 53.45,
            "go": 52.81,
            "java": 51.66,
            "ts": 36.88,
        },
    }
    expected_cpu_10m = {
        "Postgres → Postgres": {
            "python": 13.28,
            "go": 9.37,
            "java": 3.62,
            "ts": 7.08,
        },
        "Postgres → RustFS": {
            "python": 51.30,
            "go": 51.99,
            "java": 52.11,
            "ts": 41.11,
        },
    }
    expected_rss_10m = {
        "Postgres → Postgres": {
            "python": 185,
            "go": 17,
            "java": 246,
            "ts": 135,
        },
        "Postgres → RustFS": {
            "python": 238,
            "go": 30,
            "java": 248,
            "ts": 165,
        },
    }

    for sink_name, groups in sink_groups:
        for table, _ in SIZES:
            data = series(groups, table, lambda r: r["ingest_queued_to_end_s"])
            for lang, exp in expected_e2e[(sink_name, table)].items():
                got = round(data[lang][0], 2)
                if got != exp:
                    raise SystemExit(
                        f"e2e mismatch {sink_name} {table} {lang}: got {got}, expected {exp}"
                    )
        cpu = series(groups, "orders_10m", lambda r: r["ingest"]["cpu_handler_s"])
        rss = series(groups, "orders_10m", lambda r: r["ingest"]["peak_rss_mb"])
        for lang, exp in expected_cpu_10m[sink_name].items():
            got = round(cpu[lang][0], 2)
            if got != exp:
                raise SystemExit(
                    f"cpu mismatch {sink_name} {lang}: got {got}, expected {exp}"
                )
        for lang, exp in expected_rss_10m[sink_name].items():
            got = round(rss[lang][0])
            if got != exp:
                raise SystemExit(
                    f"rss mismatch {sink_name} {lang}: got {got}, expected {exp}"
                )


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--out-dir",
        type=Path,
        default=Path("docs/images"),
        help="Directory for PNG outputs (default: docs/images)",
    )
    args = parser.parse_args()

    sink_groups: list[tuple[str, dict]] = []
    for rel, name in SINKS:
        path = Path(rel)
        if not path.exists():
            raise SystemExit(f"missing results file: {path}")
        sink_groups.append((name, group(load_ok(path))))

    verify_against_summary(sink_groups)

    e2e_path = args.out_dir / "task_e2e_by_sink.png"
    cpu_path = args.out_dir / "cpu_rss_10m.png"
    plot_task_e2e(e2e_path, sink_groups)
    plot_cpu_rss_10m(cpu_path, sink_groups)
    print(f"Wrote {e2e_path}")
    print(f"Wrote {cpu_path}")


if __name__ == "__main__":
    main()
