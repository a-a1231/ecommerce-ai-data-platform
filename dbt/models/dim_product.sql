-- Grain: one row per product (current state of Silver products; deleted products are not here),
-- plus the unknown member (product_key 'unknown', product_id -1) that facts use for a product that
-- is not here (decision P2A).
select * from (
select
    {{ surrogate_key(['product_id']) }} as product_key,
    product_id,
    name as product_name,
    category,
    price as price_amount,
    prod_attr_1 as brand_code,
    coalesce(prod_flg_2 = 1, false) as is_active,
    prod_wt_g as weight_g,
    created_at as created_ts,
    updated_at as updated_ts
from {{ source('silver', 'products') }}
where _is_valid

union all

select
    'unknown' as product_key,
    -1 as product_id,
    'unknown' as product_name,
    'unknown' as category,
    cast(null as decimal(12, 2)) as price_amount,
    'unknown' as brand_code,
    false as is_active,
    cast(null as integer) as weight_g,
    cast(null as timestamp(6) with time zone) as created_ts,
    cast(null as timestamp(6) with time zone) as updated_ts
)
