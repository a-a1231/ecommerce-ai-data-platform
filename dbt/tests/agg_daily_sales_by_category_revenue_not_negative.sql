-- Fails for every row with a negative revenue_amount.
select order_date, category, revenue_amount
from {{ ref('agg_daily_sales_by_category') }}
where revenue_amount < 0
