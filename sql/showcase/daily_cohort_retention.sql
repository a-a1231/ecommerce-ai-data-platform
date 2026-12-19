-- Showcase 2 (cohort / retention with CTEs): of the customers whose first counted order was on day D,
-- what share ordered again on day D+1, D+2, ...
-- {database} = the stage's Gold database, for example edp_beta_gold. Read-only; returns aggregates only.
-- Daily cohorts, because the loaded history is only days long (weekly or monthly at real scale).
with customer_days as (
    -- grain: one row per customer per day with a counted order
    select distinct customer_id, order_date
    from {database}.fact_orders
    where counts_for_revenue and coalesce(trim(customer_id), '') <> ''
),

cohorts as (
    -- grain: one row per customer
    select customer_id, min(order_date) as cohort_date
    from customer_days
    group by customer_id
),

sizes as (
    -- grain: one row per cohort
    select cohort_date, count(*) as cohort_customers
    from cohorts
    group by cohort_date
),

activity as (
    -- grain: one row per cohort x days after the first order
    select
        c.cohort_date,
        date_diff('day', c.cohort_date, d.order_date) as days_after,
        count(*) as active_customers
    from cohorts as c
    inner join customer_days as d on d.customer_id = c.customer_id
    group by 1, 2
)

select
    a.cohort_date,
    s.cohort_customers,
    a.days_after,
    a.active_customers,
    round(100.0 * a.active_customers / s.cohort_customers, 1) as retention_pct
from activity as a
inner join sizes as s on s.cohort_date = a.cohort_date
where a.days_after > 0
order by a.cohort_date, a.days_after
