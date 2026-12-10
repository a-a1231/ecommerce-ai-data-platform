-- Grain: one row per order (orders.order_id).
-- Revenue per order is net of discounts and of the product share of refunds (decisions 3A, 4A, 8A).
-- Product share of refunds = total refunded * (total_amount - discount_amount) / the order's total
-- paid (non-failed payments), so split payments are not over-subtracted.
with orders as (
    -- grain: one row per order
    select order_id, customer_id, order_ts, total_amount, discount_amount, is_test, status
    from {{ source('silver', 'orders') }}
    where _is_valid
),

payments as (
    -- grain: one row per payment
    select order_id, amount, payment_status, refund_amount
    from {{ source('silver', 'payments') }}
    where _is_valid
),

order_status as (
    -- grain: one row per order
    select order_id, status
    from {{ source('silver', 'order_status') }}
    where _is_valid
),

payment_rollup as (
    -- grain: one row per order; payments are summed here, BEFORE joining to orders
    select
        order_id,
        sum(case when payment_status <> 'failed' then amount end) as total_paid,
        sum(coalesce(refund_amount, 0)) as total_refunded,
        max(case when payment_status in ('captured', 'partially_refunded', 'refunded') then 1 else 0 end) = 1
            as has_captured_payment
    from payments
    group by order_id
),

final as (
    -- grain: one row per order
    select
        o.order_id,
        o.customer_id,
        o.order_ts,
        {{ to_eastern_date('o.order_ts') }} as order_day,
        o.status,
        coalesce(o.status = 'cancelled', false) or coalesce(os.status = 'cancelled', false) as is_cancelled,
        coalesce(o.is_test, false) as is_test,
        coalesce(pr.has_captured_payment, false) as has_captured_payment,
        o.total_amount,
        o.discount_amount,
        cast(
            coalesce(
                pr.total_refunded * (o.total_amount - o.discount_amount) / nullif(pr.total_paid, 0),
                0
            ) as decimal(12, 2)
        ) as refund_product_share
    from orders as o
    left join payment_rollup as pr on pr.order_id = o.order_id
    left join order_status as os on os.order_id = o.order_id
)

select
    *,
    cast(
        round((total_amount - discount_amount) - refund_product_share, 2) as decimal(12, 2)
    ) as net_revenue,
    (not is_cancelled and not is_test and has_captured_payment) as counts_for_revenue
from final
