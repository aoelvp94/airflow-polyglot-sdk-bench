#!/usr/bin/env python3
"""
Drive `transform_bench`: one Dag run per (table, repetition, language).

Same rotation/warm-up pattern as run_bench.py. Languages default to
python,go,java,ts,postgres — where postgres is SQL in the warehouse for the
same keep-filter the dbt models define (not a fair SDK comparison;
recorded with language=postgres / note=postgres_sql_reference).

Usage:
  python3 bench/run_transform_bench.py --repeats 6 \\
      --langs python,go,java,ts,postgres \\
      --tables orders_1m_xform,orders_10m_xform \\
      --out results/transform/bench_raw.jsonl
"""

from __future__ import annotations

import argparse
import datetime as dt
import json
import pathlib
import sys

sys.path.insert(0, str(pathlib.Path(__file__).parent))
import airflow_api as api  # noqa: E402

DAG_ID = "transform_bench"


def _ts(s: str | None) -> dt.datetime | None:
    return dt.datetime.fromisoformat(s.replace("Z", "+00:00")) if s else None


def _secs(a: str | None, b: str | None) -> float | None:
    ta, tb = _ts(a), _ts(b)
    return round((tb - ta).total_seconds(), 3) if ta and tb else None


def one_run(lang: str, table: str, rep: int, warmup: bool) -> dict:
    run_id = api.trigger(DAG_ID, {"lang": lang, "source_table": table})
    state = api.wait_run(DAG_ID, run_id, timeout=3600)
    tis = api.task_instances(DAG_ID, run_id)
    row: dict = {
        "dag_id": DAG_ID,
        "lang": lang,
        "table": table,
        "rep": rep,
        "warmup": warmup,
        "run_id": run_id,
        "state": state,
    }
    for kind, prefix in (("noop", "noop_"), ("ingest", "transform_")):
        # "ingest_*" keys keep summarize.py / plot_results.py compatible.
        ti = tis[f"{prefix}{lang}"]
        row[f"{kind}_ti_state"] = ti["state"]
        row[f"{kind}_ti_duration_s"] = ti.get("duration")
        row[f"{kind}_queued_to_start_s"] = _secs(ti.get("queued_when"), ti.get("start_date"))
        row[f"{kind}_queued_to_end_s"] = _secs(ti.get("queued_when"), ti.get("end_date"))
        for f in ("queued_when", "start_date", "end_date"):
            row[f"{kind}_{f}"] = ti.get(f)
    if state == "success":
        rec = api.xcom(DAG_ID, run_id, "record")
        row["noop"] = rec["noop"]
        row["ingest"] = rec["ingest"]
        row["transform"] = rec.get("transform", rec["ingest"])
        row["validation"] = rec.get("validation")
    return row


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("--repeats", type=int, default=3)
    p.add_argument("--langs", default="python,go,java,ts,postgres")
    p.add_argument("--tables", default="orders_1m_xform,orders_10m_xform")
    p.add_argument("--out", default="results/transform/bench_raw.jsonl")
    p.add_argument("--no-warmup", action="store_true")
    p.add_argument("--rep-start", type=int, default=1)
    a = p.parse_args()

    langs = a.langs.split(",")
    tables = a.tables.split(",")
    out = pathlib.Path(a.out)
    out.parent.mkdir(parents=True, exist_ok=True)

    api.wait_for_dag(DAG_ID)
    api.unpause(DAG_ID)

    plan: list[tuple[str, str, int, bool]] = []
    for table in tables:
        if not a.no_warmup:
            plan.append((langs[0], table, 0, True))
        for rep in range(a.rep_start, a.rep_start + a.repeats):
            k = (rep - 1) % len(langs)
            for lang in langs[k:] + langs[:k]:
                plan.append((lang, table, rep, False))

    with out.open("a") as f:
        for i, (lang, table, rep, warm) in enumerate(plan, 1):
            row = one_run(lang, table, rep, warm)
            row["recorded_at"] = dt.datetime.now(dt.UTC).isoformat(timespec="seconds")
            f.write(json.dumps(row) + "\n")
            f.flush()
            tr = row.get("transform") or row.get("ingest") or {}
            val = row.get("validation") or {}
            print(
                f"[{i}/{len(plan)}] {table:<16} {lang:<6} rep={rep}{' (warm-up)' if warm else ''} "
                f"state={row['state']} "
                f"transform={tr.get('transform_elapsed_s')}s "
                f"handler={tr.get('handler_elapsed_s')}s "
                f"dropped={tr.get('rows_dropped')} "
                f"ok={val.get('validated')} "
                f"rss={tr.get('peak_rss_mb')}MB",
                flush=True,
            )
            if row["state"] != "success":
                print(f"  FAILED run_id={row['run_id']}", flush=True)


if __name__ == "__main__":
    main()
