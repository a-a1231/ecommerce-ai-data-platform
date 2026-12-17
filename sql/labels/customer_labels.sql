-- Customer label for the ML features (Day 11 Task 4). Athena. Read-only.
-- Grain: one row per (customer_id, feature_date), only customers WITH a row in
-- customer_features_daily on that day. No label can leak into a feature: the features are as known at the
-- end of D, the label looks only at order days D+1..D+3.
--   label = 1 if the customer has a COUNTED order (order_revenue.counts_for_revenue, the Day 5 revenue
--           rules, as known today) with order day (America/New_York) in D+1..D+3, else 0.
--   label_time = the end of D+3, New York, in UTC (the moment the label is fully known).
-- Only days D where D+3 <= the latest order day in the data, so every label has its full 3 days.
-- Placeholders (filled per stage, never a hard-coded database name):
--   {features_database} = edp_<stage>_features, {gold_database} = edp_<stage>_gold (live view).
with last_day as (
    select max(order_day) as day from {gold_database}.order_revenue
),

counted as (
    -- one row per (customer, order day) that has at least one counted order
    select distinct customer_id, order_day
    from {gold_database}.order_revenue
    where counts_for_revenue
      and customer_id is not null and trim(customer_id) <> ''
)

select
    f.customer_id,
    f.feature_date,
    at_timezone(
        with_timezone(cast(date_add('day', 4, f.feature_date) as timestamp), 'America/New_York')
            - interval '0.001' second,
        'UTC'
    ) as label_time,
    case when exists (
        select 1 from counted c
        where c.customer_id = f.customer_id
          and c.order_day > f.feature_date
          and c.order_day <= date_add('day', 3, f.feature_date)
    ) then 1 else 0 end as label
from {features_database}.customer_features_daily as f
cross join last_day as l
where date_add('day', 3, f.feature_date) <= l.day
  and f.customer_id is not null and trim(f.customer_id) <> ''
