-- Every Silver source has at least one row (task 4, decision 4A), error: a row = payments is empty.
select 'payments' as empty_source
from (select count(*) as row_count from {{ source('silver', 'payments') }}) as counted
where row_count = 0
