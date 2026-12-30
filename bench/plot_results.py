#!/usr/bin/env python3
"""
Render benchmark charts for the README from results/*/bench_raw.jsonl.

Uses the same filtering as summarize.py: drop warm-ups, keep successful runs,
median with min–max ranges. Host-side only (matplotlib); not used in Docker.

Outputs (under docs/images/ by default):
  task_e2e_by_sink.png   — median task e2e (s) per language, sink, and size
  cpu_rss_10m.png        — CPU and peak RSS at 10M, one panel per metric×sink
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
    from matplotlib.transforms import Bbox
except ImportError as e:  # pragma: no cover
    sys.stderr.write(
        "matplotlib is required to regenerate charts "
        "(host-side only: pip install matplotlib).\n"
    )
    raise SystemExit(1) from e

LANG_ORDER = ["python", "go", "java", "ts"]
LANG_LABELS = {"python": "Python", "go": "Go", "java": "Java", "ts": "TypeScript"}
LANG_COLORS = {
    "python": "#3776AB",
    "go": "#00A7C4",
    "java": "#E76F00",
    "ts": "#7B2D8E",
}

# Thin error bars; light underlay keeps them visible on bar fills.
ERR_COLOR = "#24292F"
ERR_UNDERLAY = "#FFFFFF"
ERR_LW = 1.2
ERR_CAP = 3.5
LABEL_OFFSET_PT = 4
DPI = 200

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
    ax.yaxis.grid(True, color="#D0D7DE", linewidth=0.7)
    ax.xaxis.grid(False)
    ax.spines["top"].set_visible(False)
    ax.spines["right"].set_visible(False)
    ax.spines["left"].set_color("#8B949E")
    ax.spines["bottom"].set_color("#8B949E")
    ax.tick_params(colors="#24292F", labelsize=9)
    ax.set_ylim(bottom=0)


def draw_errorbars(ax, x, meds, yerr_lo, yerr_hi) -> None:
    common = dict(fmt="none", capsize=ERR_CAP, zorder=5)
    ax.errorbar(
        x,
        meds,
        yerr=[yerr_lo, yerr_hi],
        ecolor=ERR_UNDERLAY,
        elinewidth=ERR_LW + 1.6,
        capthick=ERR_LW + 1.6,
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
    fontsize: float = 9,
) -> None:
    """Place each value label a fixed small offset above the error-bar cap."""
    for x, med, top in zip(xs, meds, err_tops):
        ax.annotate(
            fmt.format(med),
            xy=(x, top),
            xytext=(0, LABEL_OFFSET_PT),
            textcoords="offset points",
            ha="center",
            va="bottom",
            fontsize=fontsize,
            fontweight="bold",
            color="#24292F",
            annotation_clip=False,
            zorder=6,
        )


def _iter_text_artists(fig):
    """Yield (label, Text) for every text artist we care about overlapping."""
    if fig._suptitle is not None and fig._suptitle.get_text():
        yield ("suptitle", fig._suptitle)
    for i, ax in enumerate(fig.axes):
        if ax.get_title():
            yield (f"ax{i}.title", ax.title)
        if ax.xaxis.label.get_text():
            yield (f"ax{i}.xlabel", ax.xaxis.label)
        if ax.yaxis.label.get_text():
            yield (f"ax{i}.ylabel", ax.yaxis.label)
        for j, t in enumerate(ax.get_xticklabels()):
            if t.get_text():
                yield (f"ax{i}.xtick{j}", t)
        for j, t in enumerate(ax.get_yticklabels()):
            if t.get_text():
                yield (f"ax{i}.ytick{j}", t)
        for j, t in enumerate(ax.texts):
            if t.get_text():
                yield (f"ax{i}.text{j}", t)


def assert_text_layout_ok(fig, *, min_gap_px: float = 1.0) -> None:
    """Fail if any text bounding boxes overlap or extend outside the figure."""
    fig.canvas.draw()
    renderer = fig.canvas.get_renderer()
    fig_bbox = fig.bbox
    pad = 0.5

    items: list[tuple[str, Bbox]] = []
    for name, artist in _iter_text_artists(fig):
        if not artist.get_visible():
            continue
        # Slight pad for value labels/titles; ticks stay unpadded so neighboring
        # subplot spines don't create false-positive intersections.
        expand = 1.04 if ".tick" not in name else 1.0
        bbox = artist.get_window_extent(renderer).expanded(expand, expand)
        if bbox.width <= 0 or bbox.height <= 0:
            continue
        items.append((name, bbox))
        outside = (
            bbox.x0 < fig_bbox.x0 - pad
            or bbox.y0 < fig_bbox.y0 - pad
            or bbox.x1 > fig_bbox.x1 + pad
            or bbox.y1 > fig_bbox.y1 + pad
        )
        if outside:
            raise SystemExit(
                f"text '{name}' extends outside the figure: {bbox} vs {fig_bbox}"
            )

    for i in range(len(items)):
        for j in range(i + 1, len(items)):
            a_name, a = items[i]
            b_name, b = items[j]
            same_ax = a_name.split(".")[0] == b_name.split(".")[0]
            # Adjacent tick labels on the same axis are allowed to sit close.
            if same_ax and (
                (".ytick" in a_name and ".ytick" in b_name)
                or (".xtick" in a_name and ".xtick" in b_name)
            ):
                continue
            # Neighboring subplots can have y-tick labels that nearly touch at
            # the shared horizontal boundary; ignore tick↔tick across axes.
            if (".ytick" in a_name or ".xtick" in a_name) and (
                ".ytick" in b_name or ".xtick" in b_name
            ):
                continue
            inter = Bbox.intersection(a, b)
            if inter is None:
                continue
            if inter.width <= min_gap_px or inter.height <= min_gap_px:
                continue
            raise SystemExit(
                f"text overlap: '{a_name}' ∩ '{b_name}' "
                f"({inter.width:.1f}×{inter.height:.1f} px)"
            )


def plot_language_bars(
    ax,
    data: dict[str, tuple[float, float, float]],
    *,
    ylabel: str,
    title: str,
    fmt: str,
    headroom: float = 1.18,
) -> None:
    x = list(range(len(LANG_ORDER)))
    meds = [data[l][0] for l in LANG_ORDER]
    yerr_lo = [data[l][0] - data[l][1] for l in LANG_ORDER]
    yerr_hi = [data[l][2] - data[l][0] for l in LANG_ORDER]
    err_tops = [data[l][2] for l in LANG_ORDER]
    ax.bar(
        x,
        meds,
        color=[LANG_COLORS[l] for l in LANG_ORDER],
        width=0.7,
        edgecolor="#FFFFFF",
        linewidth=0.5,
        zorder=3,
    )
    draw_errorbars(ax, x, meds, yerr_lo, yerr_hi)
    ax.set_xticks(x)
    ax.set_xticklabels([LANG_LABELS[l] for l in LANG_ORDER])
    ax.set_title(title, fontsize=10, color="#24292F", pad=4)
    ax.set_ylabel(ylabel, fontsize=9, color="#24292F")
    ax.set_ylim(0, max(err_tops) * headroom)
    style_axes(ax)
    annotate_above_errorbars(ax, x, meds, err_tops, fmt, fontsize=9)


def _finish_figure(fig, out: Path) -> None:
    """Apply constrained-layout pads, validate text, and save."""
    engine = fig.get_layout_engine()
    # Reserve a slim top band for the one-line figure title; keep pads modest
    # so the title sits close to the subplot grid without a large empty gap.
    engine.set(w_pad=0.04, h_pad=0.05, hspace=0.12, wspace=0.08, rect=(0, 0, 1, 0.94))
    fig.canvas.draw()
    fig.canvas.draw()
    assert_text_layout_ok(fig)
    out.parent.mkdir(parents=True, exist_ok=True)
    fig.savefig(out, dpi=DPI, facecolor=fig.get_facecolor(), edgecolor="none")
    plt.close(fig)


def plot_task_e2e(out: Path, sink_groups: list[tuple[str, dict]]) -> None:
    fig, axes = plt.subplots(
        2,
        2,
        figsize=(8.5, 5.6),
        layout="constrained",
        facecolor="#FFFFFF",
    )
    # Footnote folded into the title (one line) so constrained layout can
    # reserve a single title band without a large empty gap.
    fig.suptitle(
        "Median task time (queued → end), n=6, Airflow 3.4.1  ·  "
        "error bars: min–max (warm-ups excluded)",
        fontsize=10,
        fontweight="bold",
        color="#24292F",
    )

    panels = [
        (0, 0, sink_groups[0], "orders_1m", "1M rows"),
        (0, 1, sink_groups[0], "orders_10m", "10M rows"),
        (1, 0, sink_groups[1], "orders_1m", "1M rows"),
        (1, 1, sink_groups[1], "orders_10m", "10M rows"),
    ]
    for row, col, (sink_name, groups), table, size_label in panels:
        data = series(groups, table, lambda r: r["ingest_queued_to_end_s"])
        plot_language_bars(
            axes[row][col],
            data,
            ylabel="Task e2e (s)",
            title=f"{sink_name} · {size_label}",
            fmt="{:.2f}",
            headroom=1.14,
        )

    _finish_figure(fig, out)


def plot_cpu_rss_10m(out: Path, sink_groups: list[tuple[str, dict]]) -> None:
    # Four panels: one per (metric × sink) so each bar has its own language tick.
    fig, axes = plt.subplots(
        2,
        2,
        figsize=(8.5, 5.6),
        layout="constrained",
        facecolor="#FFFFFF",
    )
    fig.suptitle(
        "CPU time and peak memory at 10M rows (median, n=6)  ·  "
        "error bars: min–max (warm-ups excluded)",
        fontsize=10,
        fontweight="bold",
        color="#24292F",
    )

    for col, (sink_name, groups) in enumerate(sink_groups):
        cpu = series(groups, "orders_10m", lambda r: r["ingest"]["cpu_handler_s"])
        rss = series(groups, "orders_10m", lambda r: r["ingest"]["peak_rss_mb"])
        plot_language_bars(
            axes[0][col],
            cpu,
            ylabel="CPU (s)",
            title=f"CPU · {sink_name}",
            fmt="{:.2f}",
            headroom=1.16,
        )
        plot_language_bars(
            axes[1][col],
            rss,
            ylabel="RSS (MB)",
            title=f"Peak memory · {sink_name}",
            fmt="{:.0f}",
            # Java on RustFS has a tall max whisker; leave room for the label.
            headroom=1.14,
        )

    _finish_figure(fig, out)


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


TRANSFORM_LANGS = ["python", "go", "java", "ts"]  # SDK languages
# Top-row handler panel also shows the Postgres SQL reference as its own bar.
TRANSFORM_HANDLER_ORDER = ["python", "go", "java", "ts", "postgres"]
TRANSFORM_PATH = Path("results/transform/bench_raw.jsonl")
POSTGRES_BAR_COLOR = "#8B949E"  # neutral gray — not an SDK language


def _transform_panel(
    ax,
    data: dict[str, tuple[float, float, float]],
    order: list[str],
    *,
    ylabel: str,
    title: str,
    fmt: str,
    colors: dict[str, str] | None = None,
    tick_labels: dict[str, str] | None = None,
    headroom: float = 1.2,
) -> None:
    """Bars with min–max error bars; value labels sit just above the upper caps."""
    colors = colors or LANG_COLORS
    tick_labels = tick_labels or LANG_LABELS
    x = list(range(len(order)))
    meds = [data[l][0] for l in order]
    yerr_lo = [data[l][0] - data[l][1] for l in order]
    yerr_hi = [data[l][2] - data[l][0] for l in order]
    err_tops = [data[l][2] for l in order]
    ax.bar(
        x,
        meds,
        color=[colors[l] for l in order],
        width=0.7,
        edgecolor="#FFFFFF",
        linewidth=0.5,
        zorder=3,
    )
    draw_errorbars(ax, x, meds, yerr_lo, yerr_hi)
    ax.set_xticks(x)
    ax.set_xticklabels([tick_labels[l] for l in order])
    ax.set_title(title, fontsize=10, color="#24292F", pad=4)
    ax.set_ylabel(ylabel, fontsize=9, color="#24292F")
    ax.set_ylim(0, max(err_tops) * headroom)
    style_axes(ax)
    annotate_above_errorbars(ax, x, meds, err_tops, fmt, fontsize=9)


def plot_transform(out: Path, groups: dict[tuple[str, str], list[dict]]) -> None:
    """Top: handler time with Postgres SQL as its own bar. Bottom: SDK task e2e."""
    fig, axes = plt.subplots(
        2, 2, figsize=(10.5, 7.6), layout="constrained", facecolor="#FFFFFF"
    )
    # Two-line title needs a taller reserved band than the ingestion charts.
    fig.get_layout_engine().set(
        w_pad=0.04, h_pad=0.08, hspace=0.12, wspace=0.08, rect=(0, 0, 1, 0.90)
    )
    fig.suptitle(
        "Transform benchmark: parse/clean/aggregate to fct_orders_daily grain\n"
        "error bars: min–max (warm-ups excluded)  ·  "
        "gray bar: Postgres SQL reference, transform + write (not an SDK language)",
        fontsize=10,
        fontweight="bold",
        color="#24292F",
    )

    handler_colors = {**LANG_COLORS, "postgres": POSTGRES_BAR_COLOR}
    handler_labels = {**LANG_LABELS, "postgres": "Postgres SQL"}

    def n_label(table: str) -> str:
        counts = {len(groups[(table, l)]) for l in TRANSFORM_LANGS if (table, l) in groups}
        return f"n={counts.pop()}" if len(counts) == 1 else "n varies"

    size_tables = [
        ("orders_1m_xform", "1M + 1k invalid"),
        ("orders_10m_xform", "10M + 1k invalid"),
    ]
    for col, (table, size) in enumerate(size_tables):
        label = f"{size} ({n_label(table)})"
        handler: dict[str, tuple[float, float, float]] = {}
        e2e: dict[str, tuple[float, float, float]] = {}
        for lang in TRANSFORM_LANGS:
            g = groups.get((table, lang))
            if not g:
                continue
            # Handler time = transform + write, same scope as the timed
            # Postgres SQL reference (one pass that also writes the mart).
            handler[lang] = median_minmax(
                [(r.get("transform") or r["ingest"])["handler_elapsed_s"] for r in g]
            )
            e2e[lang] = median_minmax([r["ingest_queued_to_end_s"] for r in g])
        pg_g = groups.get((table, "postgres"))
        if pg_g:
            # Postgres transform_elapsed_s is the whole timed SQL pass.
            handler["postgres"] = median_minmax(
                [(r.get("transform") or r["ingest"])["transform_elapsed_s"] for r in pg_g]
            )
        axes[0][col].set_facecolor("#FFFFFF")
        axes[1][col].set_facecolor("#FFFFFF")
        _transform_panel(
            axes[0][col],
            handler,
            [l for l in TRANSFORM_HANDLER_ORDER if l in handler],
            ylabel="Handler, transform + write (s)",
            title=f"Handler (transform + write) · {label}",
            fmt="{:.2f}",
            colors=handler_colors,
            tick_labels=handler_labels,
        )
        _transform_panel(
            axes[1][col],
            e2e,
            TRANSFORM_LANGS,
            ylabel="Task e2e (s)",
            title=f"Task e2e · {label}",
            fmt="{:.2f}",
        )

    fig.canvas.draw()
    fig.canvas.draw()
    assert_text_layout_ok(fig)
    out.parent.mkdir(parents=True, exist_ok=True)
    fig.savefig(out, dpi=DPI, facecolor=fig.get_facecolor(), edgecolor="none")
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
