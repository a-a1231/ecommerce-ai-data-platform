-- Returns a row (= the test fails) when a pass rate is missing or outside 0 to 1.
select day, layer, level, pass_rate
from {{ ref('dq_daily') }}
where pass_rate is null or pass_rate not between 0 and 1
