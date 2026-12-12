-- Reconciliation: the aggregate's revenue_amount adds up to the line_amount of the non-test lines
-- in fact_order_items. Fails (returns one row) when the two sums differ.
with aggregate_sum as (
    select coalesce(sum(revenue_amount), 0) as revenue_amount
    from {{ ref('agg_daily_sales_by_category') }}
),

fact_sum as (
    select coalesce(sum(line_amount), 0) as line_amount
    from {{ ref('fact_order_items') }}
    where not is_test_order
)

select a.revenue_amount, f.line_amount
from aggregate_sum as a
cross join fact_sum as f
where a.revenue_amount <> f.line_amount
