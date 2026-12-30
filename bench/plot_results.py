#!/usr/bin/env python3
"""
Render benchmark charts for the README from results/*/bench_raw.jsonl.

Uses the same filtering as summarize.py: drop warm-ups, keep successful runs,
median with min–max ranges. Host-side only (matplotlib); not used in Docker.

Outputs (under docs/images/ by default):
  task_e2e_by_sink.png   — median task e2e (s) per language, sink, and size
  cpu_rss_10m.png        — CPU in handler (s) and peak RSS (MB) at 10M rows
  transform_phase_by_size.png — handler (transform + write) + task e2e for the transform bench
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
    from matplotlib.patches import Patch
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


def style_axes(ax) -> None:
    ax.set_axisbelow(True)
    ax.yaxis.grid(True, color="#D0D7DE", linewidth=0.8)
    ax.xaxis.grid(False)
    ax.spines["top"].set_visible(False)
    ax.spines["right"].set_visible(False)
    ax.spines["left"].set_color("#8B949E")
    ax.spines["bottom"].set_color("#8B949E")
    ax.tick_params(colors="#24292F", labelsize=9)
    ax.set_ylim(bottom=0)


def annotate_bars(
    ax,
    bars,
    fmt: str,
    *,
    fontsize: float = 7.5,
    stagger: bool = False,
) -> None:
    ymax = ax.get_ylim()[1]
    # Sort left-to-right so stagger follows visual order in clustered groups.
    ordered = sorted(bars, key=lambda b: b.get_x())
    for i, bar in enumerate(ordered):
        h = bar.get_height()
        if h <= 0:
            continue
        # Within each sink cluster of 4 languages, lift even/odd labels apart.
        lift = ymax * (0.022 if stagger and (i % 4) % 2 else 0.006)
        ax.text(
            bar.get_x() + bar.get_width() / 2,
            h + lift,
            fmt.format(h),
            ha="center",
            va="bottom",
            fontsize=fontsize,
            color="#24292F",
            clip_on=False,
        )


def plot_task_e2e(out: Path, sink_groups: list[tuple[str, dict]]) -> None:
    fig, axes = plt.subplots(2, 2, figsize=(10.5, 7.2), facecolor="#FFFFFF")
    fig.suptitle(
        "Median task time (queued → end), n=6, Airflow 3.4.1",
        fontsize=12,
        fontweight="bold",
        color="#24292F",
        y=0.98,
    )

    panels = [
        (0, 0, sink_groups[0][0], sink_groups[0][1], "orders_1m", "1M rows"),
        (0, 1, sink_groups[0][0], sink_groups[0][1], "orders_10m", "10M rows"),
        (1, 0, sink_groups[1][0], sink_groups[1][1], "orders_1m", "1M rows"),
        (1, 1, sink_groups[1][0], sink_groups[1][1], "orders_10m", "10M rows"),
    ]

    for row, col, sink_name, groups, table, size_label in panels:
        ax = axes[row][col]
        ax.set_facecolor("#FFFFFF")
        data = series(groups, table, lambda r: r["ingest_queued_to_end_s"])
        x = list(range(len(LANG_ORDER)))
        meds = [data[l][0] for l in LANG_ORDER]
        yerr_lo = [data[l][0] - data[l][1] for l in LANG_ORDER]
        yerr_hi = [data[l][2] - data[l][0] for l in LANG_ORDER]
        colors = [LANG_COLORS[l] for l in LANG_ORDER]
        bars = ax.bar(
            x,
            meds,
            color=colors,
            width=0.72,
            edgecolor="#FFFFFF",
            linewidth=0.5,
            zorder=3,
        )
        ax.errorbar(
            x,
            meds,
            yerr=[yerr_lo, yerr_hi],
            fmt="none",
            ecolor="#57606A",
            elinewidth=1.2,
            capsize=4,
            capthick=1.2,
            zorder=4,
        )
        ax.set_xticks(x)
        ax.set_xticklabels([LANG_LABELS[l] for l in LANG_ORDER])
        ax.set_title(f"{sink_name} · {size_label}", fontsize=10, color="#24292F", pad=8)
        ax.set_ylabel("Task e2e (s)", fontsize=9, color="#24292F")
        # Headroom for value labels and error caps
        top = max(data[l][2] for l in LANG_ORDER)
        ax.set_ylim(0, top * 1.22)
        style_axes(ax)
        annotate_bars(ax, bars, "{:.2f}")

    legend = [
        Patch(facecolor=LANG_COLORS[l], edgecolor="none", label=LANG_LABELS[l])
        for l in LANG_ORDER
    ]
    fig.legend(
        handles=legend,
        loc="lower center",
        ncol=4,
        frameon=False,
        fontsize=9,
        bbox_to_anchor=(0.5, 0.01),
    )
    fig.text(
        0.5,
        0.045,
        "Error bars show min–max across measured runs (warm-ups excluded).",
        ha="center",
        fontsize=8,
        color="#57606A",
    )
    fig.tight_layout(rect=(0.02, 0.08, 0.98, 0.94))
    out.parent.mkdir(parents=True, exist_ok=True)
    fig.savefig(out, dpi=160, facecolor=fig.get_facecolor(), edgecolor="none")
    plt.close(fig)


def plot_cpu_rss_10m(out: Path, sink_groups: list[tuple[str, dict]]) -> None:
    fig, axes = plt.subplots(1, 2, figsize=(10.5, 4.6), facecolor="#FFFFFF")
    fig.suptitle(
        "CPU time and peak memory at 10M rows (median, n=6)",
        fontsize=12,
        fontweight="bold",
        color="#24292F",
        y=0.98,
    )

    n_lang = len(LANG_ORDER)
    bar_w = 0.22
    x0 = list(range(len(sink_groups)))

    # Left: CPU in handler
    ax = axes[0]
    ax.set_facecolor("#FFFFFF")
    cpu_tops: list[float] = []
    cpu_bars: list = []
    for i, lang in enumerate(LANG_ORDER):
        offsets = [xi + (i - (n_lang - 1) / 2) * bar_w for xi in x0]
        meds, los, his = [], [], []
        for _, groups in sink_groups:
            data = series(
                groups,
                "orders_10m",
                lambda r: r["ingest"]["cpu_handler_s"],
            )[lang]
            meds.append(data[0])
            los.append(data[0] - data[1])
            his.append(data[2] - data[0])
            cpu_tops.append(data[2])
        bars = ax.bar(
            offsets,
            meds,
            width=bar_w * 0.92,
            color=LANG_COLORS[lang],
            edgecolor="#FFFFFF",
            linewidth=0.4,
            zorder=3,
            label=LANG_LABELS[lang],
        )
        ax.errorbar(
            offsets,
            meds,
            yerr=[los, his],
            fmt="none",
            ecolor="#57606A",
            elinewidth=1.0,
            capsize=3,
            capthick=1.0,
            zorder=4,
        )
        cpu_bars.extend(bars)
    ax.set_xticks(x0)
    ax.set_xticklabels([name for name, _ in sink_groups], fontsize=9)
    ax.set_ylabel("CPU in handler (s)", fontsize=9, color="#24292F")
    ax.set_title("CPU time", fontsize=10, color="#24292F", pad=8)
    ax.set_ylim(0, max(cpu_tops) * 1.28)
    style_axes(ax)
    annotate_bars(ax, cpu_bars, "{:.2f}", fontsize=7, stagger=True)

    # Right: peak RSS
    ax = axes[1]
    ax.set_facecolor("#FFFFFF")
    rss_tops: list[float] = []
    rss_bars: list = []
    for i, lang in enumerate(LANG_ORDER):
        offsets = [xi + (i - (n_lang - 1) / 2) * bar_w for xi in x0]
        meds, los, his = [], [], []
        for _, groups in sink_groups:
            data = series(
                groups,
                "orders_10m",
                lambda r: r["ingest"]["peak_rss_mb"],
            )[lang]
            meds.append(data[0])
            los.append(data[0] - data[1])
            his.append(data[2] - data[0])
            rss_tops.append(data[2])
        bars = ax.bar(
            offsets,
            meds,
            width=bar_w * 0.92,
            color=LANG_COLORS[lang],
            edgecolor="#FFFFFF",
            linewidth=0.4,
            zorder=3,
            label=LANG_LABELS[lang],
        )
        ax.errorbar(
            offsets,
            meds,
            yerr=[los, his],
            fmt="none",
            ecolor="#57606A",
            elinewidth=1.0,
            capsize=3,
            capthick=1.0,
            zorder=4,
        )
        rss_bars.extend(bars)
    ax.set_xticks(x0)
    ax.set_xticklabels([name for name, _ in sink_groups], fontsize=9)
    ax.set_ylabel("Peak RSS (MB)", fontsize=9, color="#24292F")
    ax.set_title("Peak memory", fontsize=10, color="#24292F", pad=8)
    ax.set_ylim(0, max(rss_tops) * 1.32)
    style_axes(ax)
    annotate_bars(ax, rss_bars, "{:.0f}", fontsize=7, stagger=True)

    handles, labels = axes[0].get_legend_handles_labels()
    fig.legend(
        handles,
        labels,
        loc="lower center",
        ncol=4,
        frameon=False,
        fontsize=9,
        bbox_to_anchor=(0.5, 0.01),
    )
    fig.text(
        0.5,
        0.055,
        "Error bars show min–max. Warm-ups excluded; same aggregates as bench/summarize.py.",
        ha="center",
        fontsize=8,
        color="#57606A",
    )
    fig.tight_layout(rect=(0.02, 0.12, 0.98, 0.92))
    out.parent.mkdir(parents=True, exist_ok=True)
    fig.savefig(out, dpi=160, facecolor=fig.get_facecolor(), edgecolor="none")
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


TRANSFORM_LANGS = ["python", "go", "java", "ts"]  # SDK only; postgres plotted apart
TRANSFORM_PATH = Path("results/transform/bench_raw.jsonl")
TRANSFORM_LABEL_OFFSET_PT = 4


def _transform_panel(
    ax,
    data: dict[str, tuple[float, float, float]],
    *,
    ylabel: str,
    title: str,
    fmt: str,
) -> None:
    """Bars with min–max error bars; value labels sit just above the upper caps."""
    x = list(range(len(TRANSFORM_LANGS)))
    meds = [data[l][0] for l in TRANSFORM_LANGS]
    yerr_lo = [data[l][0] - data[l][1] for l in TRANSFORM_LANGS]
    yerr_hi = [data[l][2] - data[l][0] for l in TRANSFORM_LANGS]
    ax.bar(
        x,
        meds,
        color=[LANG_COLORS[l] for l in TRANSFORM_LANGS],
        width=0.7,
        edgecolor="#FFFFFF",
        linewidth=0.5,
        zorder=3,
    )
    ax.errorbar(
        x,
        meds,
        yerr=[yerr_lo, yerr_hi],
        fmt="none",
        ecolor="#24292F",
        elinewidth=1.2,
        capsize=3.5,
        capthick=1.2,
        zorder=5,
    )
    ax.set_xticks(x)
    ax.set_xticklabels([LANG_LABELS[l] for l in TRANSFORM_LANGS])
    ax.set_title(title, fontsize=10, color="#24292F", pad=4)
    ax.set_ylabel(ylabel, fontsize=9, color="#24292F")
    ax.set_ylim(0, max(data[l][2] for l in TRANSFORM_LANGS) * 1.2)
    style_axes(ax)
    for xi, lang in zip(x, TRANSFORM_LANGS):
        ax.annotate(
            fmt.format(data[lang][0]),
            xy=(xi, data[lang][2]),
            xytext=(0, TRANSFORM_LABEL_OFFSET_PT),
            textcoords="offset points",
            ha="center",
            va="bottom",
            fontsize=9,
            fontweight="bold",
            color="#24292F",
            annotation_clip=False,
            zorder=6,
        )


def plot_transform(out: Path, groups: dict[tuple[str, str], list[dict]]) -> None:
    """Two rows × two sizes: transform-phase seconds, and task e2e (SDK langs)."""
    fig, axes = plt.subplots(
        2, 2, figsize=(10.5, 7.6), layout="constrained", facecolor="#FFFFFF"
    )
    fig.get_layout_engine().set(h_pad=0.12, hspace=0.08)
    # Footnote folded into the title so nothing sits under the panels.
    fig.suptitle(
        "Transform benchmark: parse/clean/aggregate to fct_orders_daily grain\n"
        "error bars: min–max (warm-ups excluded)  ·  "
        "dashed line: Postgres SQL reference, transform + write (not an SDK language)",
        fontsize=10,
        fontweight="bold",
        color="#24292F",
    )

    def n_label(table: str) -> str:
        counts = {len(groups[(table, l)]) for l in TRANSFORM_LANGS if (table, l) in groups}
        return f"n={counts.pop()}" if len(counts) == 1 else "n varies"

    size_tables = [
        ("orders_1m_xform", "1M + 1k invalid"),
        ("orders_10m_xform", "10M + 1k invalid"),
    ]
    for col, (table, size) in enumerate(size_tables):
        label = f"{size} ({n_label(table)})"
        xform: dict[str, tuple[float, float, float]] = {}
        e2e: dict[str, tuple[float, float, float]] = {}
        for lang in TRANSFORM_LANGS:
            g = groups.get((table, lang))
            if not g:
                continue
            # Handler time = transform + write, the same scope as the timed
            # Postgres SQL reference (one pass that also writes the mart).
            xform[lang] = median_minmax(
                [(r.get("transform") or r["ingest"])["handler_elapsed_s"] for r in g]
            )
            e2e[lang] = median_minmax([r["ingest_queued_to_end_s"] for r in g])
        axes[0][col].set_facecolor("#FFFFFF")
        axes[1][col].set_facecolor("#FFFFFF")
        _transform_panel(
            axes[0][col],
            xform,
            ylabel="Handler, transform + write (s)",
            title=f"Handler (transform + write) · {label}",
            fmt="{:.2f}",
        )
        _transform_panel(
            axes[1][col],
            e2e,
            ylabel="Task e2e (s)",
            title=f"Task e2e · {label}",
            fmt="{:.2f}",
        )

        pg_g = groups.get((table, "postgres"))
        if pg_g:
            # Postgres transform_elapsed_s is the whole timed SQL (truncate +
            # aggregate insert + commit): transform + write.
            pg_med = statistics.median(
                [(r.get("transform") or r["ingest"])["transform_elapsed_s"] for r in pg_g]
            )
            ax = axes[0][col]
            ax.axhline(pg_med, color="#57606A", linestyle="--", linewidth=1.2, zorder=4)
            # Always just above the line, on the left where the Python bar is
            # taller than the line; a white backing keeps it readable.
            above = True
            ax.annotate(
                f"Postgres SQL {pg_med:.2f}s",
                xy=(0.01, pg_med),
                xycoords=ax.get_yaxis_transform(),
                xytext=(0, 3 if above else -3),
                textcoords="offset points",
                ha="left",
                va="bottom" if above else "top",
                fontsize=8,
                color="#57606A",
                zorder=6,
                bbox=dict(facecolor="#FFFFFF", edgecolor="none", alpha=0.85, pad=1.0),
            )

    out.parent.mkdir(parents=True, exist_ok=True)
    fig.savefig(out, dpi=160, facecolor=fig.get_facecolor(), edgecolor="none")
    plt.close(fig)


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

    if TRANSFORM_PATH.exists():
        xform_groups = group(load_ok(TRANSFORM_PATH))
        xform_path = args.out_dir / "transform_phase_by_size.png"
        plot_transform(xform_path, xform_groups)
        print(f"Wrote {xform_path}")
    else:
        print(f"skip transform chart: {TRANSFORM_PATH} not found")


if __name__ == "__main__":
    main()
