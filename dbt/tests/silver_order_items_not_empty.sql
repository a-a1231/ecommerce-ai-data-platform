-- Every Silver source has at least one row (task 4, decision 4A), error: a row = order_items is empty.
select 'order_items' as empty_source
from (select count(*) as row_count from {{ source('silver', 'order_items') }}) as counted
where row_count = 0
