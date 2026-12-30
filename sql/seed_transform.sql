-- Build transform-bench source tables from the clean seed, then append a fixed
-- set of deterministic invalid rows. Existing src.orders_{1m,10m} are untouched.
--
-- Usage (requires the matching clean table to exist already):
--   psql -v rows=1000000 -v tbl=orders_1m_xform -v clean=orders_1m -f seed_transform.sql
--
-- Invalid rows (1000 total, order_id = :rows+1 .. :rows+1000):
--   200 bad status, 200 amount=0, 200 amount<0, 200 bad currency, 200 empty country.
-- Languages and the dbt transform_bench models apply the same keep-filter.

\set ON_ERROR_STOP on

DROP TABLE IF EXISTS src.:tbl;
CREATE TABLE src.:tbl (LIKE src.orders_template);

INSERT INTO src.:tbl SELECT * FROM src.:clean;

-- Invalid rows that still fit the typed schema (parse/type succeed; semantic filter drops).
INSERT INTO src.:tbl (order_id, customer_id, order_ts, status, amount, currency, country, note)
SELECT
    (:rows + g)                                                   AS order_id,
    1                                                             AS customer_id,
    timestamptz '2026-06-15 12:00:00+00'                          AS order_ts,
    CASE (g - 1) % 5
        WHEN 0 THEN 'bogus'
        WHEN 1 THEN 'paid'
        WHEN 2 THEN 'paid'
        WHEN 3 THEN 'paid'
        ELSE        'paid'
    END                                                           AS status,
    CASE (g - 1) % 5
        WHEN 0 THEN 10.00
        WHEN 1 THEN 0.00
        WHEN 2 THEN -5.50
        WHEN 3 THEN 10.00
        ELSE        10.00
    END                                                           AS amount,
    CASE (g - 1) % 5
        WHEN 3 THEN '12X'   -- has a digit → fails ^[A-Z]{3}$ after upper(trim())
        ELSE        'EUR'
    END                                                           AS currency,
    CASE (g - 1) % 5
        WHEN 4 THEN ''
        ELSE        'US'
    END                                                           AS country,
    'invalid seed row'                                            AS note
FROM generate_series(1, 1000) AS g;

ALTER TABLE src.:tbl ADD PRIMARY KEY (order_id);
ANALYZE src.:tbl;

SELECT
    :'tbl' AS seeded_table,
    count(*) AS row_count,
    count(*) FILTER (
        WHERE status NOT IN ('placed','paid','shipped','delivered','returned','cancelled')
           OR amount <= 0
           OR upper(trim(currency::text)) !~ '^[A-Z]{3}$'
           OR country IS NULL
           OR country = ''
    ) AS expected_dropped,
    pg_size_pretty(pg_total_relation_size('src.' || :'tbl')) AS size
FROM src.:tbl;
