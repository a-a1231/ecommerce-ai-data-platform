-- Fails for every row whose return_rate (when not null) is below 0 or above 1.
select week_start_date, product_key, units_sold, units_returned, return_rate
from {{ ref('agg_weekly_returns_by_product') }}
where return_rate is not null and (return_rate < 0 or return_rate > 1)
