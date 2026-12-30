-- Mart grain for the transform benchmark: same grouping as fct_orders_daily.
-- Materializes as analytics.bench_mart_ref so language outputs can be compared
-- with EXCEPT. batch_id comes from the transform_bench Dag var.
{{ config(
    tags=["transform_bench"],
    materialized="table",
    alias="bench_mart_ref"
) }}

select
    '{{ var("batch_id", "ref") }}'::text as batch_id,
    order_date,
    country,
    status,
    currency,
    count(*)::bigint                     as order_count,
    sum(amount)::numeric(14, 2)          as revenue
from {{ ref('stg_orders_clean') }}
group by 1, 2, 3, 4, 5
