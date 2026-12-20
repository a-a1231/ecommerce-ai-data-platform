-- Showcase 1 (window functions): first vs repeat orders, per order day.
-- {database} = the stage's Gold database, for example edp_beta_gold. Read-only; returns aggregates only.
-- Counts only orders that count for revenue (docs/design.md section 1); blank customer_id is left out.
with counted as (
    -- grain: one row per counted order, numbered within its customer
    select
        order_id,
        order_date,
        net_revenue_amount,
        row_number() over (partition by customer_id order by order_ts, order_id) as order_number,
        date_diff(
            'hour',
            lag(order_ts) over (partition by customer_id order by order_ts, order_id),
            order_ts
        ) as hours_since_previous
    from {database}.fact_orders
    where counts_for_revenue and coalesce(trim(customer_id), '') <> ''
),

daily as (
    -- grain: one row per order day x order kind
    select
        order_date,
        if(order_number = 1, 'first', 'repeat') as order_kind,
        count(*) as orders,
        sum(net_revenue_amount) as revenue,
        approx_percentile(hours_since_previous, 0.5) as median_hours_since_previous
    from counted
    group by 1, 2
)

select
    order_date,
    order_kind,
    orders,
    cast(revenue as decimal(18, 2)) as revenue,
    round(100.0 * orders / sum(orders) over (partition by order_date), 1) as pct_of_day_orders,
    median_hours_since_previous
from daily
order by order_date, order_kind
