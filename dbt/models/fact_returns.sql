-- Grain: one row per return (Silver returns_refunds.return_id), i.e. per returned order line.
-- customer_key is the customer version valid when the return was made; product_key is 'unknown' for a
-- product that is not in dim_product. refund_amount and refund_date stay null until the refund is paid.
with returns as (
    -- grain: one row per return
    select
        return_id, order_id, order_item_id, product_id, customer_id, return_ts, return_type,
        return_reason, refund_amount, refund_ts
    from {{ source('silver', 'returns_refunds') }}
    where _is_valid
),

versions as (
    -- grain: one row per customer version
    select customer_key, customer_id, valid_from, valid_to from {{ ref('dim_customer') }}
),

products as (
    -- grain: one row per product
    select product_key, product_id from {{ ref('dim_product') }}
)

select
    r.return_id,
    r.order_id,
    r.order_item_id,
    coalesce(p.product_key, 'unknown') as product_key,
    coalesce(v.customer_key, 'unknown') as customer_key,
    r.product_id,
    r.customer_id,
    r.return_ts,
    {{ to_eastern_date('r.return_ts') }} as return_date,
    r.return_type,
    r.return_reason,
    r.refund_amount,
    r.refund_ts,
    {{ to_eastern_date('r.refund_ts') }} as refund_date
from returns as r
left join products as p on p.product_id = r.product_id
left join versions as v
    on v.customer_id = r.customer_id and r.return_ts >= v.valid_from and r.return_ts < v.valid_to
