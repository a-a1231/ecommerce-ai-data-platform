-- Grain: one row per week_start_date x product (weeks start on Monday, America/New_York days).
-- Cohort view: both measures use the SALES week of the order line (week of the order).
-- units_sold: units on order lines of non-test orders sold in the week.
-- units_returned: units on those same lines that have a return (any time, even after the week;
-- a return counts its whole line, and a line counts once however many returns it has).
-- return_rate = units_returned / units_sold, so it is always between 0 and 1; null when nothing was
-- sold. Because late returns change old weeks, a week's units_returned can grow on later runs.
with lines as (
    -- grain: one row per order line of a non-test order
    select
        i.order_item_id,
        i.product_key,
        i.quantity,
        d.week_start_date,
        exists (
            select 1 from {{ ref('fact_returns') }} as r where r.order_item_id = i.order_item_id
        ) as has_return
    from {{ ref('fact_order_items') }} as i
    inner join {{ ref('dim_date') }} as d on d.calendar_date = i.order_date
    where not i.is_test_order
),

weeks as (
    -- grain: one row per week x product
    select
        week_start_date,
        product_key,
        sum(quantity) as units_sold,
        sum(case when has_return then quantity else 0 end) as units_returned
    from lines
    group by week_start_date, product_key
)

select
    w.week_start_date,
    w.product_key,
    p.product_id,
    p.product_name,
    p.category,
    w.units_sold,
    w.units_returned,
    case
        when w.units_sold > 0 then cast(w.units_returned as double) / w.units_sold
    end as return_rate
from weeks as w
inner join {{ ref('dim_product') }} as p on p.product_key = w.product_key
