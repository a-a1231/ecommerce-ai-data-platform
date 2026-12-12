-- Grain: one row per order_date x category (America/New_York business day of the order).
-- Order lines of non-test orders only. Lines whose product is not in dim_product fall under the
-- category 'unknown'. orders counts distinct orders that have a line in the category that day;
-- revenue_amount is the sum of line_amount (before tax and shipping; not the net revenue of
-- order_revenue, which also removes refunds).
with lines as (
    -- grain: one row per order line of a non-test order
    select order_id, order_date, product_key, quantity, line_amount
    from {{ ref('fact_order_items') }}
    where not is_test_order
),

products as (
    -- grain: one row per product (and the unknown member)
    select product_key, category from {{ ref('dim_product') }}
)

select
    l.order_date,
    p.category,
    count(distinct l.order_id) as orders,
    sum(l.quantity) as units,
    cast(sum(l.line_amount) as decimal(18, 2)) as revenue_amount
from lines as l
inner join products as p on p.product_key = l.product_key
group by l.order_date, p.category
