-- Fails for every grain (funnel_date, device) that appears more than once.
select funnel_date, device, count(*) as row_count
from {{ ref('agg_daily_funnel_by_device') }}
group by funnel_date, device
having count(*) > 1
