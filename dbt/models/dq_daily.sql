-- Grain: one row per day (America/New_York business day of the run), layer and level.
-- Built from dq_history, so the Gold rows lag one run (see that model).
with checks as (
    -- grain: one row per rule per run
    select {{ to_eastern_date('run_ts') }} as day, layer, level, outcome
    from {{ ref('dq_history') }}
)

select
    day,
    layer,
    level,
    count(*) as checks_run,
    count_if(outcome <> 'Passed') as checks_failed,
    cast(count_if(outcome = 'Passed') as double) / count(*) as pass_rate
from checks
group by day, layer, level
