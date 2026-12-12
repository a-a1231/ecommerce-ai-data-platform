-- Fails for every order_date x category that appears more than once.
select order_date, category, count(*) as row_count
from {{ ref('agg_daily_sales_by_category') }}
group by order_date, category
having count(*) > 1
