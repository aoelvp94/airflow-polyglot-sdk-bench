"""
Python baseline of the transform every language implements for transform_bench.

Phases (timed separately):
  1. read       COPY source TO STDOUT into an in-memory buffer
  2. transform  parse/type each row, clean, drop invalids, aggregate in integer cents
  3. write      COPY aggregates into analytics.bench_mart_<lang>

Keep-filter (same as dbt models/transform_bench/stg_orders_clean.sql):
  - exactly 8 tab-separated fields
  - order_id / customer_id parse as positive integers
  - order_ts starts with YYYY-MM-DD (Postgres ISO timestamptz text)
  - status in {placed, paid, shipped, delivered, returned, cancelled}
  - amount parses as decimal with scale 2, amount_cents > 0
  - currency after upper(trim) matches ^[A-Z]{3}$
  - country is non-empty and not \\N

Aggregation grain matches fct_orders_daily: (order_date, country, status, currency)
→ order_count, sum(amount) as revenue (from integer cents, exact).
No dataframe libraries; stdlib + psycopg only; single-threaded.
"""

from __future__ import annotations

import re
import time
from collections import defaultdict

import psycopg
from psycopg import sql

from elt_common.metrics import Metrics

FIELDS_PER_ROW = 8
VALID_STATUS = frozenset({"placed", "paid", "shipped", "delivered", "returned", "cancelled"})
CURRENCY_RE = re.compile(r"^[A-Z]{3}$")
AMOUNT_RE = re.compile(r"^-?\d+\.\d{2}$")
DATE_PREFIX_RE = re.compile(r"^\d{4}-\d{2}-\d{2}")
NULL = "\\N"


def _ident(dotted: str) -> sql.Identifier:
    return sql.Identifier(*dotted.split("."))


def _parse_cents(amount: str) -> int | None:
    """Parse a numeric(12,2) COPY field into integer cents. No floats."""
    if not amount or amount == NULL:
        return None
    if not AMOUNT_RE.match(amount):
        return None
    neg = amount[0] == "-"
    digits = amount[1 if neg else 0 :].replace(".", "")
    if not digits.isdigit():
        return None
    cents = int(digits)
    return -cents if neg else cents


def _keep_and_key(fields: list[str]) -> tuple[str, int] | None:
    """Return (aggregate_key, amount_cents) or None if the row is dropped."""
    if len(fields) != FIELDS_PER_ROW:
        return None
    order_id, customer_id, order_ts, status, amount, currency, country, _note = fields
    if not order_id.isdigit() or int(order_id) <= 0:
        return None
    if not customer_id.isdigit() or int(customer_id) <= 0:
        return None
    if not DATE_PREFIX_RE.match(order_ts):
        return None
    if status not in VALID_STATUS:
        return None
    cents = _parse_cents(amount)
    if cents is None or cents <= 0:
        return None
    cur = currency.strip().upper()
    if not CURRENCY_RE.match(cur):
        return None
    if not country or country == NULL:
        return None
    order_date = order_ts[:10]
    return f"{order_date}\t{country}\t{status}\t{cur}", cents


def transform(cfg: dict, conn_info: dict) -> dict:
    m = Metrics()
    batch_id = cfg["batch_id"]
    # Language is implied by the target table suffix (bench_mart_<lang>).
    lang = cfg["target_table"].rsplit("_", 1)[-1]

    with psycopg.connect(**conn_info) as src, psycopg.connect(**conn_info) as dst:
        with src.cursor() as scur, dst.cursor() as dcur:
            # --- read -------------------------------------------------------
            t0 = time.perf_counter()
            buf = bytearray()
            copy_out = sql.SQL("COPY {} TO STDOUT").format(_ident(cfg["source_table"]))
            with scur.copy(copy_out) as cout:
                for row in cout:
                    buf += row
            bytes_in = len(buf)
            read_s = time.perf_counter() - t0

            # --- transform --------------------------------------------------
            t1 = time.perf_counter()
            # key -> [count, cents]
            agg: dict[str, list[int]] = defaultdict(lambda: [0, 0])
            rows_in = 0
            rows_dropped = 0
            start = 0
            # bytearray.find is available on 3.12; memoryview.index is not.
            while start < len(buf):
                end = buf.find(0x0A, start)
                if end < 0:
                    raise ValueError("truncated row at end of stream")
                line = buf[start:end].decode("utf-8")
                start = end + 1
                rows_in += 1
                parsed = _keep_and_key(line.split("\t"))
                if parsed is None:
                    rows_dropped += 1
                    continue
                key, cents = parsed
                cell = agg[key]
                cell[0] += 1
                cell[1] += cents
            rows_kept = rows_in - rows_dropped
            transform_s = time.perf_counter() - t1

            # --- write ------------------------------------------------------
            t2 = time.perf_counter()
            dcur.execute(sql.SQL("TRUNCATE {}").format(_ident(cfg["target_table"])))
            copy_in = sql.SQL("COPY {} FROM STDIN").format(_ident(cfg["target_table"]))
            out = bytearray()
            for key in sorted(agg):
                count, cents = agg[key]
                # revenue with exact scale 2 from integer cents
                sign = "-" if cents < 0 else ""
                abs_cents = abs(cents)
                revenue = f"{sign}{abs_cents // 100}.{abs_cents % 100:02d}"
                out += f"{batch_id}\t{key}\t{count}\t{revenue}\n".encode()
            with dcur.copy(copy_in) as cin:
                if out:
                    cin.write(bytes(out))
            dst.commit()
            write_s = time.perf_counter() - t2

    out_metrics = m.finish(rows_kept, bytes_in)
    out_metrics.update(
        batch_id=batch_id,
        language=lang,
        source_table=cfg["source_table"],
        target_table=cfg["target_table"],
        row_count=rows_kept,
        rows_in=rows_in,
        rows_dropped=rows_dropped,
        rows_kept=rows_kept,
        mart_rows=len(agg),
        read_elapsed_s=round(read_s, 3),
        transform_elapsed_s=round(transform_s, 3),
        write_elapsed_s=round(write_s, 3),
    )
    if transform_s > 0 and rows_in > 0:
        out_metrics["transform_rows_per_s"] = int(rows_in / transform_s)
    return out_metrics


def transform_dbt_sql(cfg: dict, conn_info: dict) -> dict:
    """
    Postgres/dbt-equivalent reference: the same keep-filter + aggregate as SQL.
    Not a fair language comparison — labeled language='dbt'. Times the SQL wall clock.
    """
    m = Metrics()
    batch_id = cfg["batch_id"]
    source = cfg["source_table"]  # e.g. src.orders_1m_xform
    target = cfg["target_table"]  # analytics.bench_mart_dbt

    # Identifier pieces must be trusted (cfg is built by our Dag).
    schema_src, table_src = source.split(".", 1)
    schema_dst, table_dst = target.split(".", 1)

    insert_sql = f"""
    INSERT INTO {schema_dst}.{table_dst}
        (batch_id, order_date, country, status, currency, order_count, revenue)
    SELECT
        %s::text,
        order_ts::date,
        country,
        status,
        upper(trim(currency::text)),
        count(*)::bigint,
        sum(amount)::numeric(14, 2)
    FROM {schema_src}.{table_src}
    WHERE status IN ('placed','paid','shipped','delivered','returned','cancelled')
      AND amount > 0
      AND upper(trim(currency::text)) ~ '^[A-Z]{{3}}$'
      AND country IS NOT NULL
      AND country <> ''
    GROUP BY 1, 2, 3, 4, 5
    """

    with psycopg.connect(**conn_info) as conn:
        with conn.cursor() as cur:
            t0 = time.perf_counter()
            cur.execute(f"SELECT count(*) FROM {schema_src}.{table_src}")
            rows_in = cur.fetchone()[0]
            cur.execute(
                f"""
                SELECT count(*) FROM {schema_src}.{table_src}
                WHERE NOT (
                    status IN ('placed','paid','shipped','delivered','returned','cancelled')
                    AND amount > 0
                    AND upper(trim(currency::text)) ~ '^[A-Z]{{3}}$'
                    AND country IS NOT NULL
                    AND country <> ''
                )
                """
            )
            rows_dropped = cur.fetchone()[0]
            # Separate statements: psycopg rejects multi-command prepared statements.
            cur.execute(f"TRUNCATE {schema_dst}.{table_dst}")
            cur.execute(insert_sql, (batch_id,))
            cur.execute(
                f"SELECT count(*), coalesce(sum(order_count),0) FROM {schema_dst}.{table_dst}"
            )
            mart_rows, rows_kept = cur.fetchone()
            conn.commit()
            sql_s = time.perf_counter() - t0

    out = m.finish(int(rows_kept), 0)
    out.update(
        batch_id=batch_id,
        language="dbt",
        source_table=source,
        target_table=target,
        row_count=int(rows_kept),
        rows_in=int(rows_in),
        rows_dropped=int(rows_dropped),
        rows_kept=int(rows_kept),
        mart_rows=int(mart_rows),
        read_elapsed_s=None,
        transform_elapsed_s=round(sql_s, 3),
        write_elapsed_s=None,
        note="postgres_sql_reference",
    )
    return out
