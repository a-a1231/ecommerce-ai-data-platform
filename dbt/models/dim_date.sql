-- Grain: one row per calendar day from var dim_date_start to dim_date_end (dbt_project.yml).
-- Calendar days are America/New_York business days (decision 1A): other tables carry the same date.
-- is_business_day = Monday to Friday (no holiday calendar).
with days as (
    -- grain: one row per day
    select cast(d as date) as calendar_date
    from unnest(
        sequence(
            cast(date '{{ var("dim_date_start") }}' as timestamp),
            cast(date '{{ var("dim_date_end") }}' as timestamp),
            interval '1' day
        )
    ) as t(d)
),

flagged as (
    select
        calendar_date,
        year(calendar_date) as year,
        quarter(calendar_date) as quarter,
        month(calendar_date) as month,
        date_format(calendar_date, '%M') as month_name,
        date_trunc('month', calendar_date) as month_start_date,
        date_trunc('week', calendar_date) as week_start_date,
        week(calendar_date) as week_of_year,
        day_of_week(calendar_date) as day_of_week,
        date_format(calendar_date, '%W') as day_name,
        day_of_week(calendar_date) >= 6 as is_weekend,
        day_of_week(calendar_date) < 6 as is_business_day,
        calendar_date = last_day_of_month(calendar_date) as is_month_end
    from days
)

select
    *,
    sum(case when is_business_day then 1 else 0 end)
        over (partition by year, month order by calendar_date) as business_day_of_month
from flagged
