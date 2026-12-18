-- Fails for every grain (funnel_date, device, category, region) that appears more than once.
select funnel_date, device, category, region, count(*) as row_count
from {{ ref('agg_daily_funnel_by_segment') }}
group by funnel_date, device, category, region
having count(*) > 1
