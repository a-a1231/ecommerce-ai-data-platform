-- Every Silver source has at least one row (task 4, decision 4A), error: a row = orders is empty.
select 'orders' as empty_source
from (select count(*) as row_count from {{ source('silver', 'orders') }}) as counted
where row_count = 0
