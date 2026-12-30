"""
Python baseline of the transform every language implements for transform_bench.

Phases (timed separately where practical):
  1. transform  stream COPY source TO STDOUT → parse/type/clean/drop → aggregate
                (read is fused with transform: rows are not buffered)
  2. write      COPY aggregates into analytics.bench_mart_<lang>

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
No dataframe libraries; stdlib + psycopg only; single-threaded; streaming.
"""

from __future__ import annotations

import time
from collections import defaultdict

import psycopg
from psycopg import sql

from elt_common.metrics import Metrics

FIELDS_PER_ROW = 8
VALID_STATUS = frozenset({"placed", "paid", "shipped", "delivered", "returned", "cancelled"})
NULL = "\\N"


def _ident(dotted: str) -> sql.Identifier:
    return sql.Identifier(*dotted.split("."))


def _parse_cents(amount: str) -> int | None:
    """Parse a numeric(12,2) COPY field into integer cents. No floats, no regex."""
    if not amount or amount == NULL:
        return None
    neg = amount[0] == "-"
    body = amount[1:] if neg else amount
    dot = body.find(".")
    if dot < 0 or len(body) - dot - 1 != 2:
        return None
    whole, frac = body[:dot], body[dot + 1 :]
    if not whole.isdigit() or not frac.isdigit():
        return None
    cents = int(whole) * 100 + int(frac)
    return -cents if neg else cents


def _is_ymd_prefix(s: str) -> bool:
    # YYYY-MM-DD at start; avoids per-row regex.
    if len(s) < 10 or s[4] != "-" or s[7] != "-":
        return False
    return s[0:4].isdigit() and s[5:7].isdigit() and s[8:10].isdigit()


def _keep_and_key(fields: list[str]) -> tuple[str, int] | None:
    """Return (aggregate_key, amount_cents) or None if the row is dropped."""
    if len(fields) != FIELDS_PER_ROW:
        return None
    order_id, customer_id, order_ts, status, amount, currency, country, _note = fields
    if not order_id.isdigit() or order_id == "0":
        return None
    if not customer_id.isdigit() or customer_id == "0":
        return None
    if not _is_ymd_prefix(order_ts):
        return None
    if status not in VALID_STATUS:
        return None
    cents = _parse_cents(amount)
    if cents is None or cents <= 0:
        return None
    cur = currency.strip().upper()
    if len(cur) != 3 or not cur.isalpha():
        return None
    if not country or country == NULL:
        return None
    return f"{order_ts[:10]}\t{country}\t{status}\t{cur}", cents


def transform(cfg: dict, conn_info: dict) -> dict:
    m = Metrics()
    batch_id = cfg["batch_id"]
    lang = cfg["target_table"].rsplit("_", 1)[-1]

    with psycopg.connect(**conn_info) as src, psycopg.connect(**conn_info) as dst:
        with src.cursor() as scur, dst.cursor() as dcur:
            # --- stream + aggregate (read fused with transform) ------------
            t0 = time.perf_counter()
            agg: dict[str, list[int]] = defaultdict(lambda: [0, 0])
            rows_in = 0
            rows_dropped = 0
            bytes_in = 0
            copy_out = sql.SQL("COPY {} TO STDOUT").format(_ident(cfg["source_table"]))
            with scur.copy(copy_out) as cout:
                # psycopg yields one CopyData message per row in text format.
                for row in cout:
                    bytes_in += len(row)
                    if not row or row[-1] != 0x0A:
                        raise ValueError("truncated row at end of stream")
                    rows_in += 1
                    line = bytes(row[:-1]).decode("utf-8")
                    parsed = _keep_and_key(line.split("\t"))
                    if parsed is None:
                        rows_dropped += 1
                        continue
                    key, cents = parsed
                    cell = agg[key]
                    cell[0] += 1
                    cell[1] += cents
            rows_kept = rows_in - rows_dropped
            transform_s = time.perf_counter() - t0

            # --- write mart -------------------------------------------------
            t1 = time.perf_counter()
            dcur.execute(sql.SQL("TRUNCATE {}").format(_ident(cfg["target_table"])))
            copy_in = sql.SQL("COPY {} FROM STDIN").format(_ident(cfg["target_table"]))
            out = bytearray()
            for key in sorted(agg):
                count, cents = agg[key]
                sign = "-" if cents < 0 else ""
                abs_cents = abs(cents)
                revenue = f"{sign}{abs_cents // 100}.{abs_cents % 100:02d}"
                out += f"{batch_id}\t{key}\t{count}\t{revenue}\n".encode()
            with dcur.copy(copy_in) as cin:
                if out:
                    cin.write(bytes(out))
            dst.commit()
            write_s = time.perf_counter() - t1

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
        # read is fused into transform when streaming; keep the key for summarize.
        read_elapsed_s=None,
        transform_elapsed_s=round(transform_s, 3),
        write_elapsed_s=round(write_s, 3),
        stream_mode="copy_row_stream",
    )
    if transform_s > 0 and rows_in > 0:
        out_metrics["transform_rows_per_s"] = int(rows_in / transform_s)
    return out_metrics


def transform_postgres_sql(cfg: dict, conn_info: dict) -> dict:
    """
    Postgres SQL reference: the same keep-filter + aggregate as the dbt models,
    executed as SQL in the warehouse. Not a fair SDK comparison — language='postgres'.

    The timed work is one pass over the source: TRUNCATE the mart, then a single
    INSERT ... SELECT that filters and aggregates. rows_in and rows_dropped are
    counted before the timer starts, and the mart totals are read after it stops,
    so the timed statement matches the handlers' transform + write.
    """
    m = Metrics()
    batch_id = cfg["batch_id"]
    source = cfg["source_table"]
    target = cfg["target_table"]  # analytics.bench_mart_postgres

    schema_src, table_src = source.split(".", 1)
    schema_dst, table_dst = target.split(".", 1)

    keep = """(
        status IN ('placed','paid','shipped','delivered','returned','cancelled')
        AND amount > 0
        AND upper(trim(currency::text)) ~ '^[A-Z]{3}$'
        AND country IS NOT NULL
        AND country <> ''
    )"""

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
    WHERE {keep}
    GROUP BY 1, 2, 3, 4, 5
    """

    with psycopg.connect(**conn_info) as conn:
        with conn.cursor() as cur:
            # Outside the timer: source totals, in one scan.
            cur.execute(
                f"""
                SELECT count(*)::bigint,
                       count(*) FILTER (WHERE NOT {keep})::bigint
                FROM {schema_src}.{table_src}
                """
            )
            rows_in, rows_dropped = cur.fetchone()

            # Timed: truncate + one filtered aggregate insert + commit.
            t0 = time.perf_counter()
            cur.execute(f"TRUNCATE {schema_dst}.{table_dst}")
            cur.execute(insert_sql, (batch_id,))
            conn.commit()
            sql_s = time.perf_counter() - t0

            # Outside the timer: mart totals.
            cur.execute(
                f"SELECT count(*), coalesce(sum(order_count),0) FROM {schema_dst}.{table_dst}"
            )
            mart_rows, rows_kept = cur.fetchone()

    out = m.finish(int(rows_kept), 0)
    out.update(
        batch_id=batch_id,
        language="postgres",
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
