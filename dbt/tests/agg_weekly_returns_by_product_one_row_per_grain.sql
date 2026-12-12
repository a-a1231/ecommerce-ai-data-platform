-- Fails for every week_start_date x product_key that appears more than once.
select week_start_date, product_key, count(*) as row_count
from {{ ref('agg_weekly_returns_by_product') }}
group by week_start_date, product_key
having count(*) > 1
