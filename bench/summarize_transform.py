#!/usr/bin/env python3
"""
Summarize results/transform/bench_raw.jsonl into Markdown tables.

Same shape as summarize.py, plus transform-phase columns (transform / write)
and dropped-row counts. The ``postgres`` language is SQL in the warehouse
(same keep-filter as the dbt models) and is listed separately — not a fair
SDK comparison. Read is fused into transform when streaming.
"""

from __future__ import annotations

import json
import statistics
import sys
from collections import defaultdict

LANG_ORDER = ["python", "go", "java", "ts", "postgres"]


def fmt(vals: list, digits: int = 2, unit: str = "") -> str:
    vals = [v for v in vals if v is not None]
    if not vals:
        return "n/a"
    med = statistics.median(vals)
    if digits == 0:
        return f"{med:,.0f}{unit} [{min(vals):,.0f}–{max(vals):,.0f}]"
    return f"{med:.{digits}f}{unit} [{min(vals):.{digits}f}–{max(vals):.{digits}f}]"


def main(path: str) -> None:
    rows = [json.loads(line) for line in open(path) if line.strip()]
    measured = [r for r in rows if not r["warmup"]]
    failed = [r for r in measured if r["state"] != "success"]
    ok = [r for r in measured if r["state"] == "success"]

    groups: dict[tuple[str, str], list[dict]] = defaultdict(list)
    for r in ok:
        groups[(r["table"], r["lang"])].append(r)

    print(
        f"Source: `{path}` — {len(ok)} successful measured runs, {len(failed)} failed, "
        f"{len(rows) - len(measured)} warm-up runs excluded.\n"
    )
    print(
        "Note: `postgres` is SQL in the warehouse for the same keep-filter + "
        "aggregate the dbt models define (wall clock of the SQL). It is a "
        "reference point, not an SDK language. SDK handlers stream COPY rows "
        "and fuse read into the transform phase. The postgres `transform` column is "
        "one timed pass (truncate + filtered aggregate insert + commit), so compare "
        "it with the SDK `handler` column (transform + write), not with `transform` "
        "alone. Postgres CPU and peak RSS are n/a: only the client process is measured.\n"
    )

    tables = sorted({t for t, _ in groups}, key=lambda t: (len(t), t))
    for table in tables:
        print(f"### {table}\n")
        print(
            "| lang | n | task e2e (s) | handler (s) | transform (s) | write (s) "
            "| rows/s (transform) | dropped | CPU (s) | peak RSS (MB) |"
        )
        print("|---|---|---|---|---|---|---|---|---|---|")
        for lang in LANG_ORDER:
            g = groups.get((table, lang))
            if not g:
                continue
            ing = [r.get("transform") or r["ingest"] for r in g]
            # postgres runs SQL in the server; the client process CPU/RSS say nothing about it.
            cpu = "n/a" if lang == "postgres" else fmt([i["cpu_handler_s"] for i in ing])
            rss = "n/a" if lang == "postgres" else fmt([i["peak_rss_mb"] for i in ing], 0)
            print(
                f"| {lang} | {len(g)} "
                f"| {fmt([r['ingest_queued_to_end_s'] for r in g])} "
                f"| {fmt([i['handler_elapsed_s'] for i in ing])} "
                f"| {fmt([i.get('transform_elapsed_s') for i in ing])} "
                f"| {fmt([i.get('write_elapsed_s') for i in ing])} "
                f"| {fmt([i.get('transform_rows_per_s') for i in ing], 0)} "
                f"| {fmt([i.get('rows_dropped') for i in ing], 0)} "
                f"| {cpu} "
                f"| {rss} |"
            )
        print()

        # Validation outcome
        vals = [r.get("validation") for r in ok if r["table"] == table]
        if vals and all(v and v.get("validated") for v in vals):
            sample = next(v for v in vals if v)
            print(
                f"Validation: all runs matched the SQL reference "
                f"(rows_in={sample['rows_in']}, dropped={sample['rows_dropped']}, "
                f"kept={sample['rows_kept']}, mart_rows={sample['mart_rows']}).\n"
            )

    print("### Startup cost (noop task, SDK languages only)\n")
    print(
        "| lang | n | noop e2e (s) | process age at handler start (s) | noop peak RSS (MB) |"
    )
    print("|---|---|---|---|---|")
    for lang in ["python", "go", "java", "ts"]:
        g = [r for r in ok if r["lang"] == lang]
        if not g:
            continue
        n = [r["noop"] for r in g]
        print(
            f"| {lang} | {len(g)} "
            f"| {fmt([r['noop_queued_to_end_s'] for r in g])} "
            f"| {fmt([x['process_age_at_start_s'] for x in n])} "
            f"| {fmt([x['peak_rss_mb'] for x in n], 0)} |"
        )
    print()
    if failed:
        print("### Failed runs\n")
        for r in failed:
            print(
                f"- {r['table']} {r['lang']} rep={r['rep']} run_id=`{r['run_id']}` "
                f"noop={r.get('noop_ti_state')} transform={r.get('ingest_ti_state')}"
            )


if __name__ == "__main__":
    main(sys.argv[1] if len(sys.argv) > 1 else "results/transform/bench_raw.jsonl")
