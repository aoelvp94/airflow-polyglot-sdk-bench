"""
Transform benchmark: one language (or the Postgres SQL reference) per run.

    plan_bench_batch ─┐
    choose_language ──┼─> noop_<lang> ─> transform_<lang>(cfg) ─> validate ─> record ─> cleanup
                      └─ (other languages skipped)

Each language streams ``src.orders_{1m,10m}_xform`` (clean seed + 1000
deterministic invalid rows), parses/types/cleans/filters in-process with
integer-cent arithmetic, and writes ``analytics.bench_mart_<lang>`` at the
``fct_orders_daily`` grain. ``validate`` rebuilds ``analytics.bench_mart_ref``
with the same SQL the dbt transform_bench models define, then checks that the
language mart matches the reference exactly (row set + dropped-row count).

``lang=postgres`` runs that SQL in the warehouse (not ``dbt run``) — timed and
recorded as a different kind of execution, not a fair SDK compare.

Schedule: none. Triggered by ``just bench-transform``. ``max_active_runs=1``.
"""

from __future__ import annotations

from datetime import timedelta

from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.sdk import Param, dag, task

from elt_common import (
    STUB_QUEUES,
    TRANSFORM_LANGS,
    TRANSFORM_SOURCE_TABLES,
    WAREHOUSE_CONN_ID,
)
from elt_common.ingest_python import conn_info_from_airflow
from elt_common.metrics import Metrics
from elt_common.transform_python import transform, transform_postgres_sql

# Ensure mart tables exist even on volumes created before this schema addition.
_ENSURE_MART_SQL = """
CREATE TABLE IF NOT EXISTS analytics.bench_mart_template (
    batch_id    text           NOT NULL,
    order_date  date           NOT NULL,
    country     text           NOT NULL,
    status      text           NOT NULL,
    currency    text           NOT NULL,
    order_count bigint         NOT NULL,
    revenue     numeric(14, 2) NOT NULL
);
CREATE TABLE IF NOT EXISTS analytics.bench_mart_python   (LIKE analytics.bench_mart_template);
CREATE TABLE IF NOT EXISTS analytics.bench_mart_go       (LIKE analytics.bench_mart_template);
CREATE TABLE IF NOT EXISTS analytics.bench_mart_java     (LIKE analytics.bench_mart_template);
CREATE TABLE IF NOT EXISTS analytics.bench_mart_ts       (LIKE analytics.bench_mart_template);
CREATE TABLE IF NOT EXISTS analytics.bench_mart_postgres (LIKE analytics.bench_mart_template);
CREATE TABLE IF NOT EXISTS analytics.bench_mart_ref      (LIKE analytics.bench_mart_template);
"""


@task
def plan_bench_batch(params: dict, run_id: str) -> dict:
    lang = params["lang"]
    src = params["source_table"]  # orders_1m_xform / orders_10m_xform
    hook = PostgresHook(postgres_conn_id=WAREHOUSE_CONN_ID)
    hook.run(_ENSURE_MART_SQL)
    # Exactly the keys the Go struct / Java POJO / TS interface declare.
    return {
        "batch_id": run_id,
        "source_table": f"src.{src}",
        "target_table": f"analytics.bench_mart_{lang}",
        "conn_id": WAREHOUSE_CONN_ID,
    }


@task.branch
def choose_language(params: dict) -> str:
    return f"noop_{params['lang']}"


@task
def noop_python() -> dict:
    return {**Metrics().finish(0, 0), "language": "python"}


@task
def noop_postgres() -> dict:
    # Postgres SQL path still records a noop so the harness shape stays uniform.
    return {**Metrics().finish(0, 0), "language": "postgres", "note": "postgres_sql_reference"}


@task.stub(queue=STUB_QUEUES["go"])
def noop_go(): ...


@task.stub(queue=STUB_QUEUES["java"])
def noop_java(): ...


@task.stub(queue=STUB_QUEUES["ts"])
def noop_ts(): ...


@task
def transform_python(cfg: dict) -> dict:
    return transform(cfg, conn_info_from_airflow(cfg["conn_id"]))


@task
def transform_postgres(cfg: dict) -> dict:
    return transform_postgres_sql(cfg, conn_info_from_airflow(cfg["conn_id"]))


@task.stub(queue=STUB_QUEUES["go"])
def transform_go(cfg: dict): ...


@task.stub(queue=STUB_QUEUES["java"])
def transform_java(cfg: dict): ...


@task.stub(queue=STUB_QUEUES["ts"])
def transform_ts(cfg: dict): ...


def _build_ref(hook: PostgresHook, source_table: str, batch_id: str) -> dict:
    """Rebuild analytics.bench_mart_ref with the dbt keep-filter + aggregate."""
    schema, table = source_table.split(".", 1)
    # Identifiers come from our Dag params (orders_*_xform); batch_id is parameterized.
    hook.run("TRUNCATE analytics.bench_mart_ref")
    hook.run(
        f"""
        INSERT INTO analytics.bench_mart_ref
            (batch_id, order_date, country, status, currency, order_count, revenue)
        SELECT
            %(batch_id)s::text,
            order_ts::date,
            country,
            status,
            upper(trim(currency::text)),
            count(*)::bigint,
            sum(amount)::numeric(14, 2)
        FROM {schema}.{table}
        WHERE status IN ('placed','paid','shipped','delivered','returned','cancelled')
          AND amount > 0
          AND upper(trim(currency::text)) ~ '^[A-Z]{{3}}$'
          AND country IS NOT NULL
          AND country <> ''
        GROUP BY 1, 2, 3, 4, 5
        """,
        parameters={"batch_id": batch_id},
    )
    rows_in = hook.get_first(f"SELECT count(*) FROM {schema}.{table}")[0]
    rows_dropped = hook.get_first(
        f"""
        SELECT count(*) FROM {schema}.{table}
        WHERE NOT (
            status IN ('placed','paid','shipped','delivered','returned','cancelled')
            AND amount > 0
            AND upper(trim(currency::text)) ~ '^[A-Z]{{3}}$'
            AND country IS NOT NULL
            AND country <> ''
        )
        """
    )[0]
    mart_rows, rows_kept = hook.get_first(
        "SELECT count(*), coalesce(sum(order_count),0)::bigint FROM analytics.bench_mart_ref"
    )
    return {
        "rows_in": int(rows_in),
        "rows_dropped": int(rows_dropped),
        "rows_kept": int(rows_kept),
        "mart_rows": int(mart_rows),
    }


@task(trigger_rule="none_failed_min_one_success")
def validate(cfg: dict, params: dict, ti=None) -> dict:
    """Compare language mart to the SQL reference (same SQL the dbt transform_bench models define; dbt itself is not run); fail on any mismatch."""
    lang = params["lang"]
    result = ti.xcom_pull(task_ids=f"transform_{lang}")
    if result is None:
        raise ValueError(f"missing transform XCom for {lang}")

    hook = PostgresHook(postgres_conn_id=cfg["conn_id"])
    ref = _build_ref(hook, cfg["source_table"], cfg["batch_id"])

    # For lang=postgres the target IS a SQL write; still compare to bench_mart_ref.
    target = cfg["target_table"]
    only_lang = hook.get_first(
        f"""
        SELECT count(*) FROM (
            SELECT order_date, country, status, currency, order_count, revenue
            FROM {target}
            EXCEPT
            SELECT order_date, country, status, currency, order_count, revenue
            FROM analytics.bench_mart_ref
        ) t
        """
    )[0]
    only_ref = hook.get_first(
        f"""
        SELECT count(*) FROM (
            SELECT order_date, country, status, currency, order_count, revenue
            FROM analytics.bench_mart_ref
            EXCEPT
            SELECT order_date, country, status, currency, order_count, revenue
            FROM {target}
        ) t
        """
    )[0]

    checks = {
        "rows_in": (result.get("rows_in"), ref["rows_in"]),
        "rows_dropped": (result.get("rows_dropped"), ref["rows_dropped"]),
        "rows_kept": (result.get("rows_kept"), ref["rows_kept"]),
        "mart_rows": (result.get("mart_rows"), ref["mart_rows"]),
        "except_lang_minus_ref": (only_lang, 0),
        "except_ref_minus_lang": (only_ref, 0),
    }
    mismatches = {k: v for k, v in checks.items() if v[0] != v[1]}
    if mismatches:
        raise ValueError(f"transform output mismatch for {lang}: {mismatches}")

    print(
        f"validated {lang}: rows_in={ref['rows_in']} dropped={ref['rows_dropped']} "
        f"kept={ref['rows_kept']} mart_rows={ref['mart_rows']} (exact match)"
    )
    return {
        "lang": lang,
        "validated": True,
        "rows_in": ref["rows_in"],
        "rows_dropped": ref["rows_dropped"],
        "rows_kept": ref["rows_kept"],
        "mart_rows": ref["mart_rows"],
        "except_diff": 0,
    }


@task(trigger_rule="none_failed_min_one_success")
def record(params: dict, ti=None) -> dict:
    lang = params["lang"]
    noop = ti.xcom_pull(task_ids=f"noop_{lang}")
    result = ti.xcom_pull(task_ids=f"transform_{lang}")
    validation = ti.xcom_pull(task_ids="validate")
    if noop is None or result is None or validation is None:
        raise ValueError(f"missing XCom for {lang}: noop={noop!r} transform={result!r} validate={validation!r}")
    return {
        "lang": lang,
        "source_table": params["source_table"],
        "noop": noop,
        "ingest": result,  # same key as ingest_bench so summarize/plot reuse works
        "transform": result,
        "validation": validation,
    }


@task
def cleanup(cfg: dict) -> None:
    hook = PostgresHook(postgres_conn_id=cfg["conn_id"])
    hook.run(f"TRUNCATE {cfg['target_table']}")
    hook.run("TRUNCATE analytics.bench_mart_ref")


@dag(
    dag_id="transform_bench",
    schedule=None,
    catchup=False,
    max_active_runs=1,
    dagrun_timeout=timedelta(minutes=90),
    tags=["benchmark", "transform"],
    params={
        "lang": Param("go", enum=list(TRANSFORM_LANGS)),
        "source_table": Param("orders_1m_xform", enum=list(TRANSFORM_SOURCE_TABLES)),
    },
)
def transform_bench():
    cfg = plan_bench_batch()
    branch = choose_language()
    noops = {
        "python": noop_python(),
        "go": noop_go(),
        "java": noop_java(),
        "ts": noop_ts(),
        "postgres": noop_postgres(),
    }
    transforms = {
        "python": transform_python(cfg),
        "go": transform_go(cfg),
        "java": transform_java(cfg),
        "ts": transform_ts(cfg),
        "postgres": transform_postgres(cfg),
    }
    validated = validate(cfg)
    recorded = record()
    for lang in TRANSFORM_LANGS:
        branch >> noops[lang] >> transforms[lang] >> validated
    validated >> recorded >> cleanup(cfg)


transform_bench()
