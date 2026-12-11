-- Every Silver source has at least one row (task 4, decision 4A), error: a row = order_status is empty.
select 'order_status' as empty_source
from (select count(*) as row_count from {{ source('silver', 'order_status') }}) as counted
where row_count = 0
