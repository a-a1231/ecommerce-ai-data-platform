-- Grain: one row per completed order (orders.order_id).
-- Completed = delivered, not cancelled in either source, not test, not fully refunded.
with orders as (
    -- grain: one row per order
    select order_id, customer_id, order_ts, is_test, status
    from {{ source('silver', 'orders') }}
    where _is_valid
),

delivered as (
    -- grain: one row per order that has a delivery time
    select order_id, status, delivered_at
    from {{ source('silver', 'order_status') }}
    where _is_valid and delivered_at is not null
),

payment_rollup as (
    -- grain: one row per order, over payments that did not fail
    select
        order_id,
        sum(amount) as total_paid,
        sum(coalesce(refund_amount, 0)) as total_refunded
    from {{ source('silver', 'payments') }}
    where _is_valid and payment_status <> 'failed'
    group by order_id
),

flagged as (
    -- grain: one row per delivered order
    select
        o.order_id,
        o.customer_id,
        {{ to_eastern_date('o.order_ts') }} as order_day,
        o.status,
        d.delivered_at,
        {{ to_eastern_date('d.delivered_at') }} as delivery_day,
        coalesce(pr.total_paid, 0) as total_paid,
        coalesce(pr.total_refunded, 0) as total_refunded,
        coalesce(o.status = 'cancelled', false) or coalesce(d.status = 'cancelled', false) as is_cancelled,
        coalesce(o.is_test, false) as is_test,
        coalesce(pr.total_paid, 0) > 0 and pr.total_refunded >= pr.total_paid as is_fully_refunded
    from orders as o
    inner join delivered as d on d.order_id = o.order_id
    left join payment_rollup as pr on pr.order_id = o.order_id
)

select
    order_id,
    customer_id,
    order_day,
    status,
    delivered_at,
    delivery_day,
    cast(total_paid as decimal(12, 2)) as total_paid,
    cast(total_refunded as decimal(12, 2)) as total_refunded
from flagged
where not is_cancelled and not is_test and not coalesce(is_fully_refunded, false)
