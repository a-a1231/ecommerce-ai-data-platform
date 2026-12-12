-- Fails for every customer that does not have exactly one current version.
select customer_id, sum(case when is_current then 1 else 0 end) as current_versions
from {{ ref('dim_customer') }}
group by customer_id
having sum(case when is_current then 1 else 0 end) <> 1
