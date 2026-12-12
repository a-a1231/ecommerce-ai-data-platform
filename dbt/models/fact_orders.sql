-- Grain: one row per order (Silver orders.order_id).
-- customer_key is the customer version valid when the order was placed ('unknown' for a blank or
-- unknown customer_id). Amounts are Silver's; net_revenue_amount and the revenue flags come from order_revenue
-- (decisions 3A, 4A, 8A), so there is one definition of revenue. The placed/shipped/delivered/cancelled
-- dates come from order_status (America/New_York days). is_first_order: the customer's earliest
-- non-test order (ties broken by order_id); false for orders with no customer.
with orders as (
    -- grain: one row per order
    select
        order_id, customer_id, order_ts, total_amount, discount_amount, tax_amount, shipping_amount,
        coalesce(is_test, false) as is_test, status as order_state, ord_chan_cd as channel_code
    from {{ source('silver', 'orders') }}
    where _is_valid
),

fulfilment as (
    -- grain: one row per order
    select order_id, status as fulfillment_status, placed_at, shipped_at, delivered_at, cancelled_at
    from {{ source('silver', 'order_status') }}
    where _is_valid
),

revenue as (
    -- grain: one row per order
    select order_id, net_revenue, is_cancelled, has_captured_payment, counts_for_revenue
    from {{ ref('order_revenue') }}
),

versions as (
    -- grain: one row per customer version
    select customer_key, customer_id, valid_from, valid_to from {{ ref('dim_customer') }}
),

first_orders as (
    -- grain: one row per order (true for each customer's earliest non-test order)
    select
        order_id,
        row_number() over (partition by customer_id order by order_ts, order_id) = 1 as is_first_order
    from orders
    where not is_test and coalesce(trim(customer_id), '') <> ''
)

select
    o.order_id,
    coalesce(v.customer_key, 'unknown') as customer_key,
    o.customer_id,
    o.order_ts,
    {{ to_eastern_date('o.order_ts') }} as order_date,
    o.order_state,
    f.fulfillment_status,
    o.channel_code,
    o.total_amount,
    o.discount_amount,
    o.tax_amount,
    o.shipping_amount,
    r.net_revenue as net_revenue_amount,
    coalesce(r.counts_for_revenue, false) as counts_for_revenue,
    coalesce(r.has_captured_payment, false) as has_captured_payment,
    o.is_test,
    coalesce(r.is_cancelled, false) as is_cancelled,
    f.shipped_at is not null as is_shipped,
    f.delivered_at is not null as is_delivered,
    {{ to_eastern_date('f.placed_at') }} as placed_date,
    {{ to_eastern_date('f.shipped_at') }} as shipped_date,
    {{ to_eastern_date('f.delivered_at') }} as delivered_date,
    {{ to_eastern_date('f.cancelled_at') }} as cancelled_date,
    date_diff('day', {{ to_eastern_date('f.placed_at') }}, {{ to_eastern_date('f.delivered_at') }})
        as days_to_deliver,
    coalesce(fo.is_first_order, false) as is_first_order
from orders as o
left join fulfilment as f on f.order_id = o.order_id
left join revenue as r on r.order_id = o.order_id
left join versions as v
    on v.customer_id = o.customer_id and o.order_ts >= v.valid_from and o.order_ts < v.valid_to
left join first_orders as fo on fo.order_id = o.order_id
