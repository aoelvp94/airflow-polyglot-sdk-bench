-- Staging for the transform benchmark. Same shape as stg_orders, plus the
-- keep-filter that the four language handlers apply in-process. Tagged
-- transform_bench so the main orders_elt_pipeline Cosmos select (tag:orders)
-- never builds it.
{{ config(tags=["transform_bench"], materialized="view") }}

select
    order_id,
    customer_id,
    order_ts,
    order_ts::date              as order_date,
    status,
    amount,
    upper(trim(currency::text)) as currency,
    country,
    note
from src.{{ var('xform_source', 'orders_1m_xform') }}
where status in ('placed', 'paid', 'shipped', 'delivered', 'returned', 'cancelled')
  and amount > 0
  and upper(trim(currency::text)) ~ '^[A-Z]{3}$'
  and country is not null
  and country <> ''
