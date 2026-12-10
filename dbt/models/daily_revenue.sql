-- Grain: one row per order_day (America/New_York business day of the order).
-- Revenue, orders and average order value over the orders that count for revenue (decision 7A:
-- AOV is a column here, not its own model).
with counted as (
    -- grain: one row per order that counts for revenue
    select order_id, order_day, net_revenue
    from {{ ref('order_revenue') }}
    where counts_for_revenue
)

select
    order_day,
    cast(sum(net_revenue) as decimal(18, 2)) as revenue,
    count(*) as orders,
    cast(round(sum(net_revenue) / count(*), 2) as decimal(12, 2)) as aov
from counted
group by order_day
