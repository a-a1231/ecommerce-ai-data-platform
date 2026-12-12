-- Grain: one row per order line (Silver order_items.order_item_id), for lines whose order is in Silver.
-- product_key is 'unknown' for a product that is not in dim_product (deleted from the catalog);
-- customer_key is the customer version valid when the order was placed ('unknown' if none).
-- line_amount = quantity * unit_price_amount - line_discount_amount.
with items as (
    -- grain: one row per order line
    select order_item_id, order_id, product_id, quantity, unit_price, item_disc_amt
    from {{ source('silver', 'order_items') }}
    where _is_valid
),

orders as (
    -- grain: one row per order
    select order_id, customer_id, order_ts, coalesce(is_test, false) as is_test
    from {{ source('silver', 'orders') }}
    where _is_valid
),

versions as (
    -- grain: one row per customer version
    select customer_key, customer_id, valid_from, valid_to from {{ ref('dim_customer') }}
),

products as (
    -- grain: one row per product
    select product_key, product_id from {{ ref('dim_product') }}
)

select
    i.order_item_id,
    i.order_id,
    coalesce(p.product_key, 'unknown') as product_key,
    coalesce(v.customer_key, 'unknown') as customer_key,
    i.product_id,
    i.quantity,
    i.unit_price as unit_price_amount,
    coalesce(i.item_disc_amt, 0) as line_discount_amount,
    cast(i.quantity * i.unit_price - coalesce(i.item_disc_amt, 0) as decimal(12, 2)) as line_amount,
    {{ to_eastern_date('o.order_ts') }} as order_date,
    o.is_test as is_test_order
from items as i
inner join orders as o on o.order_id = i.order_id
left join products as p on p.product_id = i.product_id
left join versions as v
    on v.customer_id = o.customer_id and o.order_ts >= v.valid_from and o.order_ts < v.valid_to
