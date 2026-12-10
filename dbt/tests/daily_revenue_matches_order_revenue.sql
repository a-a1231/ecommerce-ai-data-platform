-- Returns a row (= the test fails) when daily revenue does not add up to the order-level revenue.
with daily as (
    select coalesce(sum(revenue), 0) as total from {{ ref('daily_revenue') }}
),

orders as (
    select coalesce(sum(net_revenue), 0) as total
    from {{ ref('order_revenue') }}
    where counts_for_revenue
)

select daily.total as daily_total, orders.total as order_total
from daily
cross join orders
where daily.total <> orders.total
